use dope_core::{
    dope_sys::io::reactor::event::{Connect, Report, kind},
    driver::{
        self,
        life::{self, finish},
        result,
        retained::flight,
        route::{
            self, Identity, lease,
            table::{self, conn::Capacity},
        },
        schedule::{self, ready},
    },
    io::event::Entry,
    io::{
        event::{Member, net::socket},
        fd::{handles, outbound::Reserved},
        socket::{Prepared as _, option, pending::Cause},
    },
};
use dope_net::{ConfigError, Resource};
use o3::{
    alloc::array,
    depot::{arena::slab, capacity},
    mem::slot,
};
use std::mem::MaybeUninit;

use crate::client::conn::engine::Bundle;
use crate::{
    app::env,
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
            egress::{reserve::demand, storage::Lease},
            event,
            pool::{
                self,
                change::{self, close::finish_recv},
            },
            setup::{self, Native as _, Phase, Setup},
            slot::types::{self, Access as _},
        },
        wire::{
            self,
            open::{Error, Runtime as _},
        },
    },
};

type Peer<E> = <<E as env::Spec>::Transport as dope_net::Transport>::Prepared;
type Addresses<E> = array::raw::Block<MaybeUninit<Peer<E>>, capacity::Count>;
type Connections<'w, 'd, ID, N, W> = pool::Connections<
    'w,
    'd,
    ID,
    W,
    engine::Record<'w, 'd, ID, N, W>,
    engine::Input,
    <N as app::Application<'w, 'd, W, ID>>::Send,
    (),
    { client::IOV_CAP },
    demand::Fallible,
    Option<Lease<'d, ID, { client::IOV_CAP }>>,
    engine::Receipt<'w, 'd, ID, N, W>,
>;
type Prepared<'w, 'd, ID, N, W> = change::Prepared<
    'w,
    'd,
    ID,
    W,
    engine::Record<'w, 'd, ID, N, W>,
    engine::Input,
    <N as app::Application<'w, 'd, W, ID>>::Send,
    (),
    { client::IOV_CAP },
    demand::Fallible,
    Option<Lease<'d, ID, { client::IOV_CAP }>>,
    engine::Receipt<'w, 'd, ID, N, W>,
>;
type Completion<'event, 'd, K> =
    Member<'event, 'd, Entry<'d, kind::Connect, Result<(), Connect>>, K>;
type Destination<'a, 'd, ID, E> = (&'a Reserved<'d, ID>, &'a Peer<E>, &'a option::Set);
type Opening<'a, 'w, 'd, ID, N, W> =
    open::Attempt<&'a mut engine::Slot<'w, 'd, ID, N, W>, Error<'w, W>>;

pub(crate) struct Links<'w, 'd: 'w, ID: Identity + 'd, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    pub(crate) pool: Connections<'w, 'd, ID, N, E::Wire>,
    outbound: Reserved<'d, ID>,
    addresses: Addresses<E>,
    pub(crate) primary: Capacity,
}

impl<'w, 'd, ID: Identity + 'd, N, E> Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    pub(in crate::client::conn::engine) fn try_new(
        prepared: Prepared<'w, 'd, ID, N, E::Wire>,
        flights: flight::Need<ID>,
        route: lease::Claim<'d, ID>,
        primary: Capacity,
        files: table::Capacity,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, Resource> {
        let logical = prepared.capacity();
        if files.count().get() < logical.count().get() {
            return Err(Resource::Config(ConfigError::PhysicalBelowLogical {
                logical,
                physical: files,
            }));
        }
        let peers =
            array::raw::Block::try_new(logical.count(), ()).map_err(Resource::Allocation)?;
        let outbound = Reserved::try_new(driver, files).map_err(Resource::Descriptor)?;
        let flights = driver
            .storage()
            .try_flights(flights)
            .map_err(Resource::Allocation)?
            .slots();
        let (pool, _) = prepared.bind(route, flights);
        Ok(Self {
            pool,
            outbound,
            addresses: peers,
            primary,
        })
    }

    fn peer<'a>(
        peers: &'a Addresses<E>,
        fields: &types::Fields<'w, 'd, ID, E::Wire>,
    ) -> &'a Peer<E> {
        let index = fields.key.index().into_usize();
        unsafe { (*peers.as_ptr().add(index)).assume_init_ref() }
    }

    pub(in crate::client) fn destination(
        &self,
        key: pool::Parsed<'d, ID>,
    ) -> Option<Destination<'_, 'd, ID, E>> {
        let (control, (state, _)) = self.pool.slab.get(key.parts())?;
        if control.0.is_connected() {
            Some((
                &self.outbound,
                Self::peer(&self.addresses, control.fields()),
                &state.options,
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
        let denied = |cause| match cause {
            slab::Vacancy::Full => Deferred(open::Deferred::Capacity),
            slab::Vacancy::NoIdentity => Failed(open::Failure::IdentityExhausted),
        };
        let pool = &mut self.pool;
        let lease = match pool.slab.grant(&pool.pending, self.primary) {
            Ok(grant) => grant.reserve(pool.keys),
            Err(cause) => return denied(cause),
        };
        let key = lease.key();
        let fd = match self.outbound.bind(key.target()) {
            Ok(fd) => fd,
            Err(cause) => return denied(cause),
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
                        result::SubmitCause::IdentityExhausted
                        | result::SubmitCause::Reactor(_) => {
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
        unsafe {
            self.addresses
                .as_mut_ptr()
                .add(key.index().into_usize())
                .write(MaybeUninit::new(plan.peer));
        }
        open.ready_handle().set_target(key.target().dispatch());
        let setup = Setup::new(Phase::Creating(open));
        let control = types::Fields::control(setup, wire, send, key);
        Submitted(lease.insert((control, (state, None))))
    }

    pub(in crate::client) fn socket<S, X, F>(
        &mut self,
        state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
        target: ready::Target<'d>,
        done: slot::Occupied<
            '_,
            Entry<'d, kind::Socket, Result<handles::CreatedSlot<'d>, socket::Failure>>,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        S: attempt::Retire<'d, E::Transport, ID>,
        S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
        X: liveness::Schedule<'d, ID, Peer<E>>,
    {
        use dope_core::io::event::net::socket::Failure;

        let (token, done) = Entry::<_, Result<_, _>>::consume(done);
        let key = match self.pool.keys.parse(token) {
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
        let (control, (local, _)) = row.get_mut();
        let owner = local.owner.attempt();
        let cause = match done {
            Err(error) => event::ConnectError::Create(error),
            Ok(made) => {
                let (native, (_, fields)) = control;
                let Some((phase, space)) = native.take() else {
                    return;
                };
                let joined = match phase {
                    Phase::Creating(creating) => {
                        handles::CreatedSlot::join(made, creating, token).map_err(Phase::Creating)
                    }
                    stale => Err(stale),
                };
                let fd = match joined {
                    Ok(fd) => fd,
                    Err(stale) => {
                        space.insert(stale);
                        return;
                    }
                };
                let addr = Self::peer(&self.addresses, fields);
                // SAFETY: Links owns this generation's address cell and descriptor until retirement.
                let result = unsafe {
                    io.flights.try_connect(
                        driver.context(),
                        fields.key.target(),
                        fd,
                        &local.options,
                        addr,
                    )
                };
                match result {
                    Ok(owner) => {
                        space.insert(Phase::Connecting(owner));
                        return;
                    }
                    Err(error) => {
                        let (fd, cause) = error.into_parts();
                        space.insert(Phase::Idle(fd));
                        match cause {
                            Cause::Submit(error) => event::ConnectError::Admission(error),
                            Cause::Option(error) => event::ConnectError::Option(error),
                        }
                    }
                }
            }
        };
        let (resident, recv) = row.select();
        <S as fail::Fail<'w, 'd, Bundle<ID, N, S, E, X, F>, N::Failure>>::fail(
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
        state: &mut engine::State<'w, 'd, Bundle<ID, N, S, E, X, F>>,
        drive: &engine::Drive<'d, ID>,
        done: Completion<'event, 'd, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Completion<'event, 'd, K>>
    where
        N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
        S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
        X: liveness::Schedule<'d, ID, Peer<E>>,
        N: app::Connected<
                'w,
                'd,
                E::Wire,
                ID,
                <S as attempt::Contract<'d, ID>>::Receipt,
                S::Target,
            >,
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
        let slot = resident.get_mut();
        let control = &mut slot.0;
        let closing = control.fields().engine.lifecycle.is_closing();
        let cause = match setup::connected(&mut control.0, done.get()) {
            setup::Completion::Stale => return Err(done),
            setup::Completion::Ready if !closing => {
                state
                    .liveness
                    .cancel(control, target, deadline::Kind::Connect);
                let (local, _) = &slot.1;
                let owner = local.owner.attempt();
                match recv.rearm.submit(slot, io.flights, driver.context()) {
                    Ok(()) => {
                        let peer = Self::peer(&self.addresses, slot.0.fields());
                        phase::connected(
                            state,
                            target,
                            (resident, recv),
                            (peer, drive, owner, now),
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
                    .cancel(control, target, deadline::Kind::Connect);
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
        let (local, _) = &slot.1;
        let owner = local.owner.attempt();
        <S as fail::Fail<'w, 'd, Bundle<ID, N, S, E, X, F>, N::Failure>>::fail(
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
        let pool = &mut self.pool;
        let Some(cap) = pool.slab.finish(finish.credit()) else {
            return;
        };
        for index in cap {
            let Some((resident, mut recv)) = finish_recv::<ID, E::Wire, _, engine::Input, _, _>(
                &mut pool.slab,
                index,
                &mut pool.runtime,
                finish,
            ) else {
                continue;
            };
            let key = recv.rearm.key();
            {
                let (lane, queue) = pool.egress.lanes.bind_mut(key);
                queue.row.account().cancel(finish.region_token());
                let _ = pool.egress.flights.reclaim(lane);
                let (native, region) = finish.regions();
                while let Some(head) = queue.front(native) {
                    let body = head.pop();
                    app::cancel::<_, ID>(app.send_events(), body.split().0, region);
                }
            }
            recv.rearm.remove();
            resident.into_entry().retire().split(|row| {
                drop(change::finish::<ID, E::Wire, _, engine::Input, _, _>(
                    row,
                    recv,
                    &pool.pending,
                    &mut pool.runtime,
                    finish,
                ));
            });
        }
    }
}
