use std::{mem::ManuallyDrop, ptr};

use dope_core::{
    dope_sys::io::reactor::event::{Connect, Entry, Report, kind},
    driver::{
        self,
        life::{self, finish},
        result,
        retained::flight,
        route::{self, Identity, lease, table::conn::Capacity},
        schedule::{self, ready},
    },
    io::{
        event::{Member, net::socket},
        fd::{handles, outbound::Reserved},
        socket::{Prepared as _, pending::Cause},
    },
};
use o3::{depot::arena::slab, mem::slot};

use crate::{
    app::{env, receive::Owned},
    client::{
        self, app, attempt,
        close::Reason,
        conn::engine::{
            liveness,
            ops::{
                close::{self, sealed::close_entry},
                fail, phase,
            },
            transfer::send,
        },
        conn::{self, engine, open},
        deadline, side,
    },
    network::{
        conn::{
            egress::{credit, reserve::demand, storage::Lease},
            event,
            pool::{
                self,
                change::{self, close::finish_recv},
                outbound,
                recv::storage::tail,
            },
            setup,
            slot::types,
        },
        wire::{
            self,
            open::{Error, Runtime as _},
            receive::{Policy, reserve::Kind as _},
        },
    },
};

type Peer<E> = <<E as env::Spec>::Transport as dope_net::Transport>::Prepared;
type Connections<'w, 'd, ID, N, W> = pool::Connections<
    'w,
    'd,
    ID,
    W,
    engine::Record<'w, 'd, ID, N, W>,
    Owned,
    <N as app::Application<'w, 'd, W, ID>>::Send,
    (),
    { client::IOV_CAP },
    demand::Fallible,
    Option<Lease<'d, { client::IOV_CAP }>>,
    engine::Receipt<'w, 'd, ID, N, W>,
>;
type Prepared<'w, 'd, ID, N, W> = change::raw::Prepared<
    'w,
    'd,
    ID,
    W,
    engine::Record<'w, 'd, ID, N, W>,
    Owned,
    <N as app::Application<'w, 'd, W, ID>>::Send,
    (),
    { client::IOV_CAP },
    demand::Fallible,
    Option<Lease<'d, { client::IOV_CAP }>>,
    engine::Receipt<'w, 'd, ID, N, W>,
>;
type Completion<'event, 'd, K> =
    Member<'event, 'd, Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>, K>;
type Destination<'a, 'w, 'd, ID, N, E> = (
    &'a Reserved<'d, ID>,
    &'a Peer<E>,
    &'a engine::Record<'w, 'd, ID, N, <E as env::Spec>::Wire>,
);
type Opening<'a, 'w, 'd, ID, N, W> =
    open::Attempt<&'a mut engine::Slot<'w, 'd, ID, N, W>, Error<'w, W>>;

pub(crate) struct Links<'w, 'd: 'w, ID: Identity + 'd, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    pub(crate) pool: ManuallyDrop<Connections<'w, 'd, ID, N, E::Wire>>,
    outbound: Reserved<'d, ID>,
    addresses: pool::raw::AddressTable<'d, ID, Peer<E>>,
    pub(crate) primary: Capacity,
}

impl<'w, 'd, ID: Identity + 'd, N, E> Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    pub(in crate::client::conn::engine) fn bind(
        bound: outbound::Prepared<'d, ID, Peer<E>, Prepared<'w, 'd, ID, N, E::Wire>>,
        route: lease::Claim<'d, ID>,
        primary: Capacity,
    ) -> Self {
        let outbound::Prepared {
            prepared,
            flights,
            reservation: outbound,
            addresses: peers,
        } = bound;
        let pool = prepared.bind(route, flights);
        Self {
            pool: ManuallyDrop::new(pool),
            outbound,
            addresses: peers,
            primary,
        }
    }

    pub(in crate::client) fn destination(
        &self,
        key: pool::Key<'d, ID>,
    ) -> Option<Destination<'_, 'w, 'd, ID, N, E>> {
        let entry = self.pool.slab.get(key.parts())?;
        if entry.control.io().is_connected() {
            Some((
                &self.outbound,
                self.addresses.prepared(&entry.control),
                &entry.state,
            ))
        } else {
            None
        }
    }

    pub(crate) fn open(
        &mut self,
        attempt: attempt::Id<'d, ID>,
        plan: &attempt::StreamTarget<E::Transport>,
        driver: &mut driver::Local<'d>,
    ) -> Opening<'_, 'w, 'd, ID, N, E::Wire> {
        use open::Attempt::{Deferred, Failed, Submitted};
        let pool = &mut *self.pool;
        let lease = match pool.pending.reserve(&mut pool.slab.slab, self.primary) {
            Ok(lease) => lease,
            Err(slab::Vacancy::Full) => return Deferred(open::Deferred::Capacity),
            Err(slab::Vacancy::IdentityExhausted) => {
                return Failed(open::Failure::IdentityExhausted);
            }
        };
        let key = pool.keys.bind_table(lease.key());
        let fd = match self.outbound.bind(key.target()) {
            Ok(fd) => fd,
            Err(slab::Vacancy::Full) => return Deferred(open::Deferred::Capacity),
            Err(slab::Vacancy::IdentityExhausted) => {
                return Failed(open::Failure::IdentityExhausted);
            }
        };
        let (wire, send) = match pool.runtime.try_open() {
            Ok(Some(opened)) => opened,
            Ok(None) => return Deferred(open::Deferred::WireBackpressure),
            Err(error) => return Failed(open::Failure::Wire(error)),
        };
        let open =
            match handles::Creation::try_new(driver, &pool.flights, fd, plan.peer.stream_spec()) {
                Ok(open) => open,
                Err(error) => {
                    let outcome = match error.cause() {
                        result::SubmitCause::Full => Deferred(open::Deferred::Submission(error)),
                        result::SubmitCause::IdentityExhausted => {
                            Failed(open::Failure::Submission(error))
                        }
                    };
                    drop(lease);
                    pool.runtime.retry(wire, send);
                    return outcome;
                }
            };
        let state = conn::State::opening(side::Primary::new(attempt), plan.options);
        // SAFETY: the resident vacancy and address table share this Links owner's extent.
        unsafe { self.addresses.write(key, plan.peer) };
        let setup = setup::Setup::Creating(open);
        setup.ready_handle().set_target(key.target().dispatch());
        let entry = lease.stage(ManuallyDrop::new(types::Entry::new(
            setup, wire, send, key, state,
        )));
        Submitted(entry.publish().into_mut())
    }

    pub(in crate::client) fn socket<S, X, F>(
        &mut self,
        state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        target: ready::Target<'d>,
        done: slot::Occupied<
            '_,
            Entry<
                flight::Complete<'d>,
                kind::Socket,
                Result<handles::CreatedSlot<'d>, socket::Failure>,
            >,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        S: attempt::Control<'d, E::Transport, ID>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, Peer<E>>,
    {
        use dope_core::io::event::net::socket::Failure;

        let (token, done) = Entry::<_, _, Result<_, _>>::consume(done);
        let keys = *self.pool.keys;
        let key = match keys.parse(token) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return,
        };
        let (slab, io) = self.pool.parts();
        let Ok(mut row) = slab.try_row(key) else {
            return;
        };
        let done = match done {
            Ok(made) => Ok(made),
            Err(Failure::Create(error)) => Err(error),
            Err(Failure::Retired) => return,
        };
        let slot = &mut **row.get_mut();
        let owner = slot.state.owner.attempt();
        let opts = slot.state.options();
        let cause = match done {
            Err(error) => event::ConnectError::Create(error),
            Ok(made) => {
                let addr = self.addresses.prepared(&slot.control);
                // SAFETY: Links owns this generation's address cell and descriptor until retirement.
                let result = unsafe {
                    setup::raw::created(
                        &mut slot.control,
                        made,
                        token,
                        &opts,
                        addr,
                        io.flights,
                        driver.context(),
                    )
                };
                match result {
                    setup::Submission::Pending => return,
                    setup::Submission::Failed(cause) => match cause {
                        Cause::Submit(error) => event::ConnectError::Admission(error),
                        Cause::Option(error) => event::ConnectError::Option(error),
                    },
                }
            }
        };
        let (resident, recv) = row.select(keys);
        <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
            &mut state.controller,
            &mut state.app,
            owner,
            cause,
            driver.context(),
        );
        drop(close_entry::<false, _, _, _, _, _, _>(
            state,
            target,
            (resident, recv),
            Reason::Transport,
            io,
            turn,
            driver,
        ));
    }

    pub(in crate::client) fn try_connect<'event, K: route::Selection, S, X, F>(
        &mut self,
        state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        drive: &engine::Drive<'d, ID>,
        done: Completion<'event, 'd, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Completion<'event, 'd, K>>
    where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, Peer<E>>,
        N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
        S: attempt::Connected<
                'd,
                E::Transport,
                ID,
                <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
            >,
    {
        let now = driver.driver_ref().clock().now();

        let target = drive.target();
        let key = match self.pool.keys.parse(done.get().token()) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return Err(done),
        };
        let (slab, io) = self.pool.parts();
        let (mut resident, mut recv) = match slab.try_entry(key) {
            Ok(pair) => pair,
            Err(_) => return Err(done),
        };
        let slot = &mut **resident.get_mut();
        let closing = slot.control.engine.lifecycle.is_closing();
        let cause = match setup::raw::connected(&mut slot.control.engine.establish, done.get()) {
            setup::Completion::Stale => return Err(done),
            setup::Completion::Ready if !closing => {
                state
                    .liveness
                    .cancel(&slot.control, target, deadline::Kind::Connect);
                let owner = slot.state.owner.attempt();
                match recv.rearm.submit(slot, io.flights, driver.context()) {
                    Ok(()) => {
                        phase::connected(
                            state,
                            target,
                            (resident, recv),
                            (&self.addresses, drive, owner, now),
                            io,
                            turn,
                            driver,
                        );
                        return Ok(());
                    }
                    Err(failure) => event::ConnectError::Admission(failure),
                }
            }
            setup::Completion::Failed(error) => {
                state
                    .liveness
                    .cancel(&slot.control, target, deadline::Kind::Connect);
                match error {
                    Connect::Option(error) => event::ConnectError::Option(error),
                    Connect::Connect(error) => event::ConnectError::Connect(error),
                }
            }
            setup::Completion::Cancelled | setup::Completion::Ready => {
                drop(close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
                    (resident, recv),
                    Reason::Transport,
                    io,
                    turn,
                    driver,
                ));
                return Ok(());
            }
        };
        let owner = slot.state.owner.attempt();
        <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
            &mut state.controller,
            &mut state.app,
            owner,
            cause,
            driver.context(),
        );
        drop(close_entry::<false, _, _, _, _, _, _>(
            state,
            target,
            (resident, recv),
            Reason::Transport,
            io,
            turn,
            driver,
        ));
        Ok(())
    }

    pub(crate) fn finish(
        &mut self,
        app: &mut N,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let pool = &mut *self.pool;
        pool.slab.detach(finish.credit());
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) = tail::Slot::at(&mut pool.slab, *pool.keys, index)
            else {
                continue;
            };
            let key = recv.rearm.key();
            finish_recv::<ID, E::Wire, _, Owned, engine::Receipt<'w, 'd, ID, N, E::Wire>>(
                &mut resident,
                &mut recv,
                &mut pool.runtime,
                finish,
            );
            {
                let (lane, queue) = pool.egress.lanes.bind_mut(key);
                credit::Lane::new(queue).cancel(finish.region_token());
                drop(lane.take());
                let (native, region) = finish.regions();
                while let Some(body) = queue.pop_front(native) {
                    app::cancel::<_, ID>(app.send_events(), body.split().0, region);
                }
            }
            recv.rearm.remove();
            let mut backing = resident.into_entry().retire().into_uninit();
            // SAFETY: retirement keeps the initialized slot exclusively reserved until backing drops.
            let types::Entry { control, state } =
                &mut **unsafe { backing.get_mut().assume_init_mut() };
            // SAFETY: native work finished; control and state have disjoint destruction rights.
            let send = unsafe { change::raw::release::<false, _, _>(control) };
            pool.pending.retire(key);
            drop(recv.storage);
            <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Reserve::release::<ID>(
                send,
                &mut pool.runtime,
            );
            // SAFETY: only the application state remains initialized in the withdrawn slot.
            unsafe { ptr::drop_in_place(state) };
        }
    }
}

impl<'w, 'd, ID: Identity + 'd, N, E> Drop for Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    fn drop(&mut self) {
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut *self.pool;
        keys.advance_to(slab.next_epoch());
        // SAFETY: the pool is ManuallyDrop. Its disjoint fields and each live entry
        // are destroyed once, with the flight directory released before the residents.
        unsafe {
            ptr::drop_in_place(keys);
            ptr::drop_in_place(flights);
            for entry in slab.slab.iter_mut() {
                ManuallyDrop::drop(entry);
            }
            ptr::drop_in_place(slab);
            ptr::drop_in_place(egress);
            ptr::drop_in_place(runtime);
            ptr::drop_in_place(pending);
        }
    }
}
