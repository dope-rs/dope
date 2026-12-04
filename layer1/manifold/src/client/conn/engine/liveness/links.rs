use crate::network::conn::{event, setup};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::{
    dope_sys::io::reactor::event::{Connect, Entry, kind},
    driver::{
        life,
        retained::flight,
        route,
        schedule::{self, ready},
    },
    io::{
        event::{Member, net::socket},
        fd::handles,
        socket::pending::Cause,
    },
};
use o3::depot;
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ptr,
};

use dope_core::{
    driver::{
        life::finish,
        route::{Identity, table::conn::Capacity},
    },
    io::fd::outbound::Reserved,
};
use o3::mem::slot;

use crate::{
    app::{env, receive::Owned},
    client::{
        self, app, attempt,
        close::Reason,
        conn::engine,
        conn::engine::{
            liveness,
            ops::{close, fail, phase},
            transfer::send,
        },
        deadline,
    },
    network::{
        conn::{
            egress::{credit, reserve::demand, storage::Lease},
            pool::{
                self,
                change::{self, close::finish_recv},
                outbound::AddressTable,
                recv::{
                    input,
                    storage::{self, tail},
                },
            },
        },
        wire::{
            self,
            receive::{self, reserve::Kind},
        },
    },
};

pub(crate) struct Links<'w, 'd: 'w, ID: Identity + 'd, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    pub(crate) pool: ManuallyDrop<
        pool::Connections<
            'w,
            'd,
            ID,
            E::Wire,
            engine::Record<'w, 'd, ID, N, E::Wire>,
            Owned,
            N::Send,
            (),
            { client::IOV_CAP },
            demand::Fallible,
            Option<Lease<'d, { client::IOV_CAP }>>,
            engine::Receipt<'w, 'd, ID, N, E::Wire>,
        >,
    >,
    pub(crate) outbound: Reserved<'d, ID>,
    pub(crate) addresses: AddressTable<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    pub(crate) primary: Capacity,
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, E> Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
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
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        use dope_core::io::event::net::socket::Failure;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut *self.pool;
        let (token, done) = Entry::<_, _, Result<_, _>>::consume(done);
        let key = match keys.parse(token) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return,
        };
        let tail::Table {
            slab: nodes,
            tail,
            storage,
        } = slab;
        let Ok(mut entry) = nodes.access().try_occupied(key.parts()) else {
            return;
        };
        let done = match done {
            Ok(made) => Ok(made),
            Err(Failure::Create(error)) => Err(error),
            Err(Failure::Retired) => return,
        };
        let slot = &mut **entry.get_mut();
        let owner = slot.state.owner.attempt();
        let opts = slot.state.options();
        let cause = match done {
            Err(error) => event::ConnectError::Create(error),
            Ok(made) => {
                let addr = self.addresses.prepared(&slot.control);
                match change::raw::created(
                    &mut slot.control.engine.establish,
                    made,
                    token,
                    &opts,
                    addr,
                    key.target(),
                    flights,
                    driver.context(),
                ) {
                    setup::Submission::Pending => return,
                    setup::Submission::Failed(cause) => match cause {
                        Cause::Submit(error) => event::ConnectError::Admission(error),
                        Cause::Option(error) => event::ConnectError::Option(error),
                    },
                }
            }
        };
        let resident = tail::Slot { entry, tail };
        let recv = unsafe { depot::raw::Proof::new((storage, key)) }.into();
        <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
            &mut state.controller,
            &mut state.app,
            owner,
            cause,
            driver.context(),
        );
        drop(close::close_entry::<false, _, _, _, _, _, _>(
            state,
            target,
            resident,
            recv,
            Reason::Transport,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        ));
    }

    pub(in crate::client) fn try_connect<'event, K: route::Selection, S, X, F>(
        &mut self,
        state: &mut engine::State<'w, 'd, ID, N, S, E, X, F>,
        drive: &engine::Drive<'d, ID>,
        done: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<
        (),
        Member<'event, 'd, Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>, K>,
    >
    where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
        S: attempt::Connected<
                'd,
                E::Transport,
                ID,
                <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
            >,
    {
        let now = driver.driver_ref().clock().now();
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut *self.pool;
        let target = drive.target();
        let key = match keys.parse(done.get().token()) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return Err(done),
        };
        let (mut resident, mut recv) = match slab.try_entry(key) {
            Ok(pair) => pair,
            Err(_) => return Err(done),
        };
        let slot = &mut **resident.get_mut();
        let closing = slot.control.engine.lifecycle.is_closing();
        let cause = match change::raw::connected(&mut slot.control.engine.establish, done.get()) {
            setup::Completion::Stale => return Err(done),
            setup::Completion::Ready if !closing => {
                state
                    .liveness
                    .cancel(&slot.control, target, deadline::Kind::Connect);
                let owner = slot.state.owner.attempt();
                match recv.rearm.submit(slot, flights, driver.context()) {
                    Ok(()) => {
                        phase::connected(
                            state,
                            target,
                            resident,
                            recv,
                            &self.addresses,
                            drive,
                            owner,
                            now,
                            flights,
                            egress,
                            runtime,
                            pending,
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
                drop(close::close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
                    resident,
                    recv,
                    Reason::Transport,
                    flights,
                    egress,
                    runtime,
                    pending,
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
        drop(close::close_entry::<false, _, _, _, _, _, _>(
            state,
            target,
            resident,
            recv,
            Reason::Transport,
            flights,
            egress,
            runtime,
            pending,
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
        if let Some(storage) =
            <<<<E::Wire as wire::Spec>::Receive as receive::Policy<E::Wire>>::Reserve as Kind<
                E::Wire,
            >>::Store<<Owned as input::Mode<E::Wire>>::Storage> as storage::raw::Mode>::credits::<
                engine::Receipt<'w, 'd, ID, N, E::Wire>,
            >(&pool.slab.storage.storage)
        {
            finish.credit().detach(storage);
        }
        if pool.slab.is_empty() {
            return;
        }
        for index in pool.slab.capacity() {
            let Some((mut resident, mut recv)) = tail::Slot::at::<
                <<<E::Wire as wire::Spec>::Receive as receive::Policy<E::Wire>>::Reserve as Kind<
                    E::Wire,
                >>::Store<<Owned as input::Mode<E::Wire>>::Storage>,
                _,
            >(&mut pool.slab, *pool.keys, index) else {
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
                while let Some(body) = queue.take_front(native) {
                    let mut body = ManuallyDrop::new(body);
                    let (payload, _) = body.get_mut();
                    let backing =
                        unsafe { &mut *ptr::from_mut(payload).cast::<MaybeUninit<N::Send>>() };
                    let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
                    app::cancel::<_, ID>(app.send_events(), payload, region);
                }
            }
            let pointer = ptr::from_mut(&mut **resident.get_mut());
            let tail::Slot { entry, tail: _ } = resident;
            recv.rearm.remove();
            let backing = entry.retire().into_uninit();
            let send = unsafe { change::raw::release::<false, _, _>(&raw mut (*pointer).control) };
            pool.pending.retire(key);
            drop(recv.storage);
            <<<E::Wire as wire::Spec>::Receive as receive::Policy<E::Wire>>::Reserve as Kind<
                E::Wire,
            >>::release::<ID>(send, &mut pool.runtime);
            unsafe { change::raw::drop_state(pointer) };
            drop(backing);
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, E> Drop for Links<'w, 'd, ID, N, E>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
{
    fn drop(&mut self) {
        let pool = {
            let pool = &mut *self.pool;
            let next = pool.slab.next_epoch();
            pool.keys.advance_to(next);
            ptr::from_mut(pool)
        };
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).keys));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).flights));
        }
        {
            let slab = unsafe { &mut *ptr::addr_of_mut!((*pool).slab) };
            for value in slab.slab.iter_mut() {
                unsafe { ManuallyDrop::drop(value) };
            }
        }
        unsafe { ptr::drop_in_place(ptr::addr_of_mut!((*pool).slab)) };
        unsafe {
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).egress));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).runtime));
            ptr::drop_in_place(ptr::addr_of_mut!((*pool).pending));
        }
    }
}
