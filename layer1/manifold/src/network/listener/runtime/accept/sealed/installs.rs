use crate::network::listener::sealed::finish;
use std::{pin::Pin, task::Poll};

use crate::network::{
    Owned, Setup,
    conn::{
        Cause, setup,
        slot::types::{self, Access as _},
    },
    listener::{
        self, conn,
        handler::{Application as _, failures},
        native, topology,
    },
    wire::open::Runtime as _,
};
use dope_core::{
    dope_sys::io::reactor::{
        complete::flags::Flow,
        event::{Report, kind},
    },
    driver::{
        self, life,
        retained::flight,
        route::{self, Identity},
        schedule,
    },
    io::{event::net::accept::Failure, socket::pending},
};
use o3::{
    base::Either,
    depot::{arena::slab, capacity},
};

use crate::network::listener::runtime::accept::{
    self,
    capture::Capture,
    open,
    sealed::{Invalid as _, Rejected, WireFailure, peers::Full},
};

type Placed<'p, 'd, N, B> = slot::Occupied<'p, <N as native::Policy>::Connection<'d>, B>;

pub(in crate::network::listener::runtime::accept) trait Offer<'e, 'd, ID: Identity, C: Capture>:
    Sized
{
    type Native: native::Policy;
    type Socket: Discard;
    type Bound<'p, B>: Discard
    where
        'd: 'p;
    type Error;
    type Ready<'p>;

    fn prepare<'p>(
        self,
        mode: &'p mut <Self::Native as accept::Source>::State<'d, ID, C>,
        flights: &'p mut accept::Slots<'d, ID, Self::Native, C>,
        open: bool,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Ready<'p>, Rejected<'e, 'd, C::Invalid>>;

    fn take<'p>(
        ready: Self::Ready<'p>,
        source: &<Self::Native as accept::Source>::Listener<'d, ID>,
    ) -> accept::Offered<Self::Socket, C::Peer<'p>, Self::Error, C::Invalid>
    where
        'e: 'p;

    fn bind<'p, B>(
        socket: Self::Socket,
        source: &<Self::Native as accept::Source>::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        place: slot::Vacant<'p, <Self::Native as native::Policy>::Connection<'d>, B>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Bound<'p, B>, listener::AcceptError>
    where
        'd: 'p;

    fn tune<'p, B>(
        socket: Self::Bound<'p, B>,
        source: &<Self::Native as accept::Source>::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> accept::Tuned<Placed<'p, 'd, Self::Native, B>, Self::Bound<'p, B>>
    where
        'd: 'p;

    fn decline(
        ready: Self::Ready<'_>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        drop(ready)
    }
}

pub(in crate::network::listener::runtime::accept) trait Discard {
    fn discard<'d, ID: Identity>(
        self,
        target: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );
}

pub(in crate::network::listener::runtime::accept) fn install<'e, 'w, 'd: 'w + 'e, P, I>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
    offer: I,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<bool, I::Error>
where
    P: topology::Spec<'w, 'd>,
    I: Offer<'e, 'd, P::Id, P::Capture, Native = listener::Native<'w, 'd, P>>,
{
    let cause = 'install: {
        let this = root.as_mut().project();
        let keys = this.owner.pool.keys;
        let open = this.schedule.is_open();
        let (slab, egress, mut call) = listener::Dispatch::parts(this, turn.reborrow());
        let accept = call.accept.as_mut().project();
        let ready = match offer.prepare(accept.mode, accept.flights, open, driver) {
            Ok(ready) => ready,
            Err(rejected) => break 'install Either::Left(rejected),
        };
        let grant = {
            let granted = slab.grant(call.writer.pending, *accept.capacity);
            match granted {
                Ok(grant) => grant,
                Err(slab::Vacancy::Full) => {
                    drop(granted);
                    I::decline(ready, driver);
                    if slab.available() == capacity::Count::EMPTY {
                        call.accept.pause(driver);
                    }
                    return Ok(false);
                }
                Err(slab::Vacancy::NoIdentity) => {
                    drop(granted);
                    I::decline(ready, driver);
                    break 'install Either::Right(listener::AcceptError::IdentityExhausted);
                }
            }
        };
        let Some(source) = accept.fd.as_ref() else {
            I::decline(ready, driver);
            return Ok(false);
        };
        let (fd, peer) = I::take(ready, source)?;
        let peer = match peer {
            Ok(peer) => peer,
            Err(cause) => {
                fd.discard(
                    accept::edge::<P::Id>(driver.driver_ref(), *accept.capacity),
                    driver,
                );
                WireFailure::<'w, 'd, P>::open_failed(
                    call.app,
                    failures::Open::Peer(cause.cause()),
                );
                return Ok(true);
            }
        };
        let (wire, send) = match call.runtime.try_open() {
            Ok(Some(opened)) => opened,
            Ok(None) => {
                fd.discard(
                    accept::edge::<P::Id>(driver.driver_ref(), *accept.capacity),
                    driver,
                );
                return Ok(true);
            }
            Err(error) => {
                fd.discard(
                    accept::edge::<P::Id>(driver.driver_ref(), *accept.capacity),
                    driver,
                );
                WireFailure::<'w, 'd, P>::open_failed(call.app, failures::Open::Wire(error));
                return Ok(true);
            }
        };
        let lease = grant.reserve(keys);
        let key = lease.key();
        let (admit, input) = match P::Capture::admit::<P::Id>(accept.quota, &peer) {
            Ok(admitted) => admitted,
            Err(Full) => {
                fd.discard(key.target(), driver);
                drop(lease);
                call.runtime.retry(wire, send);
                return Ok(true);
            }
        };
        let placed = lease.try_place(|row, seed| {
            let (seed, control) = seed.split();
            let (seed, state) = seed.split();
            let (seed, fields) = seed.split();
            let (head, record, entry) = row.split(seed);
            let (native, rest, control) = head.split(control);
            let (conn, permit, state) = record.split(state);
            let fd = match I::bind(fd, source, key.target(), native, driver) {
                Ok(fd) => fd,
                Err(cause) => {
                    accept::release(accept.quota, admit);
                    call.runtime.retry(wire, send);
                    return Err(Some(Either::Right(cause)));
                }
            };
            let app_conn = match call.app.as_ref().connection(
                driver.driver_ref().random_seed(),
                input,
                call.authority,
            ) {
                Ok(value) => conn.insert(value),
                Err(error) => {
                    accept::release(accept.quota, admit);
                    fd.discard(key.target(), driver);
                    call.runtime.retry(wire, send);
                    return Err(Some(Either::Left(error)));
                }
            };
            let (setup, outcome) = match I::tune(
                fd,
                source,
                key.target(),
                call.writer.flights,
                driver.context(),
            ) {
                Ok(tuned) => tuned,
                Err((fd, error)) => {
                    accept::release(accept.quota, admit);
                    fd.discard(key.target(), driver);
                    call.runtime.retry(wire, send);
                    driver.accept_error(
                        key.target().operation::<kind::Accept>().erase_route(),
                        Failure::Option(error),
                        Flow::Last,
                    );
                    return Err(None);
                }
            };
            let (storage, target, pair) = rest.split(fields);
            let rest = pair.insert(
                storage.insert(send),
                target.insert(types::Fields::new(wire, key)),
            );
            let control = control.insert(setup, rest);
            let state = state.insert(app_conn, permit.insert(admit));
            Ok((entry.insert(control, state), outcome))
        });
        let (mut resident, recv, outcome) = match placed {
            Ok(placed) => placed,
            Err(Some(Either::Right(cause))) => break 'install Either::Right(cause),
            Err(Some(Either::Left(error))) => {
                failures::Build::rejected(error, call.app);
                return Ok(true);
            }
            Err(None) => return Ok(true),
        };
        if resident.is_full() {
            call.accept.as_mut().pause(driver);
        }
        if let Poll::Ready(result) = outcome {
            let recv = recv.bind();
            let (output, queue) = egress.lanes.bind_mut(key);
            match result {
                Ok(()) => open::finish(resident, recv, &mut call, output, queue, driver),
                Err(cause) => {
                    let (conn, _) = resident.get_mut();
                    match cause {
                        pending::Cause::Submit(error) => {
                            output.fail(conn::Failure::Submit(error));
                            conn.discard(Cause::Setup);
                        }
                        pending::Cause::Option(error) => {
                            output.fail(conn::Failure::Option(error));
                        }
                    }
                    let _ = finish::<false, P::Id, P::App>(
                        resident,
                        recv,
                        (true, false),
                        &mut call,
                        output,
                        queue,
                        driver,
                    );
                }
            }
        }
        return Ok(true);
    };
    match cause {
        Either::Left(rejected) => super::reject(root, rejected, turn, driver),
        Either::Right(cause) => {
            root.as_mut().project().accept.failed(cause);
            root.seal(driver);
        }
    }
    Ok(false)
}

use failures::Policy as _;

use dope_core::io::{fd::handles::Descriptor, socket};
use o3::mem::slot;
impl Discard for slot::Occupied<'_, Descriptor<'_>> {
    fn discard<'d, ID: Identity>(
        self,
        _: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        driver.release(self);
    }
}

impl Discard for socket::raw::Accepted {
    fn discard<'d, ID: Identity>(
        self,
        target: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let Err(error) = self.close() {
            driver.close_error(target, error);
        }
    }
}

impl<B> Discard for slot::Occupied<'_, Owned<'_>, B> {
    fn discard<'d, ID: Identity>(
        self,
        target: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let Err(error) = setup::close(self) {
            driver.close_error(target, error);
        }
    }
}

impl<B> Discard
    for (
        slot::Occupied<'_, Descriptor<'_>>,
        slot::Vacant<'_, Setup<'_>, B>,
    )
{
    fn discard<'d, ID: Identity>(
        self,
        _: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        driver.release(self.0);
    }
}
