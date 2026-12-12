use crate::network::Setup;
use crate::network::conn::Cause;
use std::{pin::Pin, task::Poll};

use crate::{
    app::env,
    network::{
        conn::slot::types,
        listener::{
            self, conn,
            handler::{self, failures},
            native,
            writer::state,
        },
        wire::open::Runtime as _,
    },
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
use o3::depot::{arena::slab, capacity};

use crate::network::listener::runtime::accept::{
    self, capture::Capture, open, sealed::peers::Full,
};

pub(in crate::network::listener::runtime::accept) trait Offer<'d, ID: Identity>:
    Sized
{
    type Native: native::Policy;
    type Socket: Discard;
    type Bound<'p>: Discard
    where
        'd: 'p;
    type Error;
    type Peer;
    type Invalid;

    fn take(
        self,
        source: &<Self::Native as accept::raw::Source>::Listener<'d, ID>,
    ) -> accept::Offered<Self::Socket, Self::Peer, Self::Error, Self::Invalid>;

    fn bind<'p>(
        socket: Self::Socket,
        source: &<Self::Native as accept::raw::Source>::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        place: slot::Vacant<'p, <Self::Native as native::Policy>::Connection<'d>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Bound<'p>, listener::AcceptError>
    where
        'd: 'p;

    fn tune<'p>(
        socket: Self::Bound<'p>,
        source: &<Self::Native as accept::raw::Source>::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> accept::Tuned<
        slot::Occupied<'p, <Self::Native as native::Policy>::Connection<'d>>,
        Self::Bound<'p>,
    >
    where
        'd: 'p;

    fn decline(self, _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        drop(self)
    }
}

pub(in crate::network::listener::runtime::accept) trait Discard {
    fn discard<'d, ID: Identity>(
        self,
        target: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );
}

pub(in crate::network::listener::runtime::accept) fn install<'w, 'd: 'w, ID, A, E, I>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    offer: I,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<bool, I::Error>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID, Native = I::Native>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
    I: Offer<
            'd,
            ID,
            Peer = <listener::Captured<'w, 'd, ID, A, E> as Capture>::Peer,
            Invalid = <listener::Captured<'w, 'd, ID, A, E> as Capture>::Invalid,
        >,
{
    let cause = 'install: {
        let this = root.as_mut().project();
        let keys = this.owner.pool.keys;
        let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
        let grant = {
            let granted = slab.grant(call.writer.pending, call.accept.capacity);
            match granted {
                Ok(grant) => grant,
                Err(slab::Vacancy::Full) => {
                    drop(granted);
                    offer.decline(driver);
                    if slab.available() == capacity::Count::EMPTY {
                        call.accept.pause(driver);
                    }
                    return Ok(false);
                }
                Err(slab::Vacancy::IdentityExhausted) => {
                    drop(granted);
                    offer.decline(driver);
                    break 'install listener::AcceptError::IdentityExhausted;
                }
            }
        };
        let accept = call.accept.as_mut().project();
        let Some(source) = accept.fd.as_ref() else {
            offer.decline(driver);
            return Ok(false);
        };
        let (fd, peer) = offer.take(source)?;
        let peer = match peer {
            Ok(peer) => peer,
            Err(cause) => {
                fd.discard(
                    accept::edge::<ID>(driver.driver_ref(), *accept.capacity),
                    driver,
                );
                A::WireFailure::open_failed(
                    call.app,
                    failures::Open::Peer(
                        <listener::Captured<'w, 'd, ID, A, E> as Capture>::invalid(cause),
                    ),
                );
                return Ok(true);
            }
        };
        let (wire, send) = match call.runtime.try_open() {
            Ok(Some(opened)) => opened,
            Ok(None) => {
                fd.discard(
                    accept::edge::<ID>(driver.driver_ref(), *accept.capacity),
                    driver,
                );
                return Ok(true);
            }
            Err(error) => {
                fd.discard(
                    accept::edge::<ID>(driver.driver_ref(), *accept.capacity),
                    driver,
                );
                A::WireFailure::open_failed(call.app, failures::Open::Wire(error));
                return Ok(true);
            }
        };
        let mut lease = grant.reserve(keys);
        let key = lease.key();
        let (admit, input) = match <listener::Captured<'w, 'd, ID, A, E> as Capture>::admit::<ID>(
            accept.quota,
            &peer,
        ) {
            Ok(admitted) => admitted,
            Err(Full) => {
                fd.discard(key.target(), driver);
                drop(lease);
                call.runtime.retry(wire, send);
                return Ok(true);
            }
        };
        let (conn, native, fields) = accept::raw::Fields::split(lease.uninit());
        let fd = match I::bind(fd, source, key.target(), native, driver) {
            Ok(fd) => fd,
            Err(cause) => {
                if let Some(admit) = admit {
                    call.accept.as_mut().release(admit);
                }
                call.runtime.retry(wire, send);
                break 'install cause;
            }
        };
        let app_conn = match call.app.as_ref().connection(
            driver.driver_ref().random_seed(),
            input,
            call.authority,
        ) {
            Ok(value) => conn.insert(value),
            Err(error) => {
                if let Some(admit) = admit {
                    call.accept.as_mut().release(admit);
                }
                fd.discard(key.target(), driver);
                drop(lease);
                call.runtime.retry(wire, send);
                failures::Build::rejected(error, call.app);
                return Ok(true);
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
                if let Some(admit) = admit {
                    call.accept.as_mut().release(admit);
                }
                fd.discard(key.target(), driver);
                call.runtime.retry(wire, send);
                driver.accept_error(
                    key.target().operation::<kind::Accept>().erase_route(),
                    Failure::Option(error),
                    Flow::Last,
                );
                drop(app_conn);
                return Ok(true);
            }
        };
        // SAFETY: the grant selects a row in the same fixed extent as the writer arena.
        let home = unsafe { call.writer.writes.home(key) };
        let (output, queue) = egress.lanes.bind_mut(key);
        *output = conn::Control {
            send: state::Send::new(home),
            failure: None,
        };
        fields.write(types::Entry::new(
            (),
            wire,
            send,
            key,
            conn::State {
                conn: (),
                admission: admit,
            },
        ));
        let _ = (app_conn.into_uninit(), setup.into_uninit());
        // SAFETY: both initialized field owners transfer destruction here; write filled every other field.
        let (mut resident, recv) = unsafe { lease.publish() };
        if resident.is_full() {
            call.accept.as_mut().pause(driver);
        }
        if let Poll::Ready(result) = outcome {
            let recv = recv.into();
            match result {
                Ok(()) => open::finish(resident, recv, &mut call, output, queue, driver),
                Err(cause) => {
                    let conn = &mut **resident.get_mut();
                    match cause {
                        pending::Cause::Submit(error) => {
                            output.fail(conn::Failure::Submit(error));
                            conn.discard(Cause::Setup);
                        }
                        pending::Cause::Option(error) => {
                            output.fail(conn::Failure::Option(error));
                        }
                    }
                    let _ = listener::raw::finish::<false, ID, A>(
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
    root.as_mut().project().accept.failed(cause);
    root.seal(driver);
    Ok(false)
}

use failures::Policy as _;

use crate::network::conn::setup;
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

impl Discard for slot::Occupied<'_, setup::Owned<'_>> {
    fn discard<'d, ID: Identity>(
        self,
        target: route::Target<'d, ID>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let Err(error) = setup::raw::close(self) {
            driver.close_error(target, error);
        }
    }
}

impl Discard
    for (
        slot::Occupied<'_, Descriptor<'_>>,
        slot::Vacant<'_, Setup<'_>>,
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
