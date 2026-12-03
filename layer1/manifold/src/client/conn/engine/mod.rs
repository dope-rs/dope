use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    ops::ControlFlow,
    pin, ptr, task, time,
};
use {
    dope_core::{
        dope_sys::io::reactor::event::{Connect, Entry, Item, Report, kind},
        driver::route::kind::Any,
    },
    o3::base::num::Epoch,
};

use crate::network::wire::open::Runtime;
use dope_core::{
    Errno,
    driver::{
        self,
        life::{self, finish::Finish},
        retained::flight,
        route::{self, Identity, indices},
        schedule::{
            self,
            clock::{self, timer},
            ready::{self, wake},
        },
        settings,
    },
    executor,
    io::{
        event::{Dispatch, Member, Selected, net::socket},
        fd::handles,
        socket::pending::Cause,
        transfer::Len,
    },
    topology::lending,
};
use dope_net::link::egress::Config;
use o3::{base::time::Positive, depot, mem::slot};

use crate::{
    app::{
        creation, env,
        receive::{self, Owned, ingress::Consumer},
    },
    client::{
        self,
        app::{self, request::Mode as _, resume},
        attempt,
        close::{Directive, Reason, Request as _},
        conn::{self, Id, claim, closing},
        deadline, session,
        side::{self, complete::Complete, mode::Mode, startup::Startup},
    },
    network::{
        client::cycle::Cycle,
        conn::{
            egress::{self, credit, flight::Lease, reserve::demand},
            event::{self, SendOutcome},
            pool::{
                self, change, outbound, pending,
                recv::{
                    Borrow,
                    controls::Control,
                    delivery, input, reserve,
                    storage::{queue::Ops as _, tail},
                },
            },
            setup,
            slot::{transmit::outcome::Retention, types},
        },
        wire::{
            self,
            receive::{Policy, Reserve, publication, publication::Policy as _, reserve::Kind as _},
            send::Availability,
        },
    },
    service::{
        self,
        bindings::failures::{self, end},
        discover, sync,
    },
    timing,
};

use self::{
    drive::policy::finish,
    liveness::turn,
    ops::{close, dial, fail, opens, phase},
    shutdown::state,
    transfer::{receiver, send},
};
use send::Policy as _;

mod drive;
pub(crate) mod liveness;
pub(crate) mod ops;
pub(crate) mod shutdown;
pub(in crate::client) mod transfer;

type Storage<'w, 'd, ID, N, W> =
    <<N as app::Application<'w, 'd, W, ID>>::Continuation as resume::Mode<
        'w, 'd, W, N, ID,
    >>::Storage;

type Record<'w, 'd, ID, N, W> =
    conn::State<'d, session::Connection<'w, 'd, ID, N, W>, side::Primary<'d, ID>>;

type Slot<'w, 'd, ID, N, W> = types::Entry<'w, 'd, ID, W, Record<'w, 'd, ID, N, W>>;

type Resident<'a, 'w, 'd, ID, N, W> =
    tail::Slot<'a, ManuallyDrop<Slot<'w, 'd, ID, N, W>>, ID, input::Tail<'w, 'd, W, Owned>>;

type Receive<'a, 'w, 'd, ID, N, W> = Borrow<
    'a,
    'd,
    ID,
    input::Ingress<W, Owned>,
    publication::Receipt<W, <N as app::Application<'w, 'd, W, ID>>::Receipt>,
>;

pub(crate) struct State<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) liveness:
        liveness::State<'d, ID, <E::Transport as dope_net::Transport>::Prepared, X>,
    pub(crate) app: N,
    pub(crate) failure: F,
    pub(crate) ingress: Storage<'w, 'd, ID, N, E::Wire>,
    pub(crate) controller: S,
    pub(in crate::client) side: X,
    pub(in crate::client) shutdown: state::State,
    connection_lifetime: Option<Positive>,
}

#[pin_project::pin_project(!Unpin)]
pub struct Machine<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X = side::Disabled, F = failures::Root>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub(crate) links: liveness::Links<'w, 'd, ID, N, E>,
    pub(crate) state: State<'w, 'd, ID, N, S, E, X, F>,
    #[pin]
    pub(crate) drive: Drive<'d, ID>,
    pub(crate) discovery: S::Discovery,
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, S, E, X, F> Machine<'w, 'd, ID, N, S, E, X, F>
where
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    pub fn session(&self) -> &N {
        &self.state.app
    }

    pub fn session_mut(self: pin::Pin<&mut Self>) -> &mut N {
        &mut self.project().state.app
    }

    pub fn conn_mut(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Option<&mut N::ConnState> {
        let this = self.project();
        let slot = this.links.pool.slab.access().get(conn.key().parts())?;
        Some(&mut slot.state.phase.as_mut()?.conn.conn_state)
    }

    pub fn try_wake(self: pin::Pin<&mut Self>, conn: Id<'d, ID>) -> Result<(), Id<'d, ID>> {
        let this = self.project();
        let Some(slot) = this.links.pool.slab.get(conn.key().parts()) else {
            return Err(conn);
        };
        slot.io().wake_target().wake();
        Ok(())
    }

    fn receive_ctrl<'event, const EOF: bool, T, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        member: Member<'event, 'd, Entry<flight::Complete<'d>, kind::Recv, Item<T>>, K>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        F: failures::Source<N>,
        F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
            delivery::Ownership<E::Wire, input::Ingress<E::Wire, Owned>>,
        T: Control<'d, EOF>,
    {
        let token = member.get().token();
        let flow = member.get().flow();
        let this = self.project();
        let pool = &mut *this.links.pool;
        let state = this.state;
        let target = this.drive.target();
        let Ok(key) = pool.keys.parse(token) else {
            driver.received(token, flow, T::result(member.get().data()));
            drop(member.into_slot());
            return;
        };
        let Ok((resident, recv)) = pool.slab.try_entry(key.connection()) else {
            driver.received(token, flow, T::result(member.get().data()));
            drop(member.into_slot());
            return;
        };
        receiver::control::<true, EOF, ID, N, S, E, X, F, T>(
            state,
            target,
            resident,
            recv,
            member.into_slot(),
            &pool.flights,
            &mut pool.egress,
            &mut pool.runtime,
            &pool.pending,
            turn,
            driver,
        );
    }

    pub(in crate::client) fn flush_recv(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        let pool = &mut *this.links.pool;
        if let Err((mut resident, recv, cause)) =
            pool.slab
                .flush_recv(*pool.keys, &pool.flights, &mut pool.runtime, turn, driver)
        {
            let state = &mut resident.get_mut().state;
            let error = this.state.controller.rejected(state.owner.attempt(), cause);
            closing::Closing::apply(
                state.closing.state.get_mut(),
                Directive::from_receive(event::ParkError::Submit(error)),
            );
            pool.pending.bound(recv.rearm.key()).wake();
        }
    }

    pub fn prepare<R>(
        wire: R,
        ingress: Storage<'w, 'd, ID, N, E::Wire>,
        failure: F,
        app: N,
        ctl: S,
        aux: X,
        caps: side::Capacities,
        egress: Config,
        ttl: Option<Positive>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error>
    where
        X: Startup<'d, ID>,
        S::Discovery: Default,
        R: change::Prepare<'w, 'd, ID, E::Wire>,
    {
        let (aux, io, total) =
            aux.prepare::<<E::Transport as dope_net::Transport>::Prepared>(caps, driver)?;
        let main = caps.primary();
        let count = total.entries().get();
        let capacity = driver.driver_ref().outbound_cap().count().get();
        if count > capacity {
            return Err(creation::Error::Config(
                crate::ConfigError::ConnectorOutboundCapacity {
                    requested: count,
                    available: capacity,
                },
            ));
        }
        let edge = indices::Edge::from(total);
        let (retain, bytes) = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::prepare(
            &app, &ingress, main,
        )?;
        let wanted = main.scale::<1>();
        let have = ctl.capacity();
        if wanted > have {
            return Err(creation::Error::Attempt(attempt::ResizeError {
                requested: wanted,
                available: have,
            }));
        }
        let setup = demand::Fallible::prepare(egress, main);
        let base = change::raw::Storage::<
            ID,
            N::Send,
            (),
            { client::IOV_CAP },
            _,
            Option<Lease<'d, { client::IOV_CAP }>>,
        >::try_new(setup, driver)?
        .prepare::<E::Wire, Record<'w, 'd, ID, N, E::Wire>, Owned, _, publication::Receipt<E::Wire, N::Receipt>>(
            retain, bytes, wire, driver,
        )?;
        let timer = driver.driver_ref().timer();
        let stop = state::State::new();
        let handle = driver.driver_ref();
        let target = handle.targets::<ID>().bind(edge.slot(), Epoch::INITIAL);
        let ready = handle
            .ready()
            .make_slot(target.dispatch())
            .map_err(creation::Error::Ready)?;
        let drive = Drive::new(timer, ready).map_err(creation::Error::Timer)?;
        let bound = outbound::Prepared::<
            ID,
            E::Transport,
            _,
            _,
            _,
            _,
            _,
            { client::IOV_CAP },
            _,
            _,
            _,
            _,
        >::try_reserve(base, total.into(), driver)?;
        let bound = bound.try_flights(driver.storage())?;
        let route = ctl.claim(&mut driver.storage())?;
        let outbound::Prepared {
            prepared,
            flights,
            reservation: outbound,
            addresses: peers,
        } = bound;
        let pool = unsafe { prepared.commit(flights).bind(route) };
        let liveness = match liveness::State::try_new(main.into(), io, timer) {
            Ok(liveness) => liveness,
            Err(error) => {
                drop(pool);
                drop(outbound);
                drop(peers);
                return Err(error);
            }
        };
        let side = aux.start(drive.target());
        Ok(Self {
            links: liveness::Links {
                pool: ManuallyDrop::new(pool),
                outbound,
                addresses: peers,
                primary: main,
            },
            state: State {
                liveness,
                app,
                failure,
                ingress,
                controller: ctl,
                side,
                shutdown: stop,
                connection_lifetime: ttl,
            },
            drive,
            discovery: Default::default(),
        })
    }

    pub(in crate::client::conn::engine) fn run(
        mut self: pin::Pin<&mut Self>,
        work: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        mut active: bool,
    ) where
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
        X: Complete<'w, 'd, ID, N, S, E, F>,
        Self: opens::Phase<'d>,
    {
        for _ in 0..X::COUNT {
            let drive = self.as_mut().project().drive;
            let drive = drive.get_mut();
            if work.maint().remaining() == 0 {
                if active {
                    drive.slot.activate();
                }
                return;
            }
            let step = drive.phase;
            drive.phase = if step + 1 == X::COUNT { 0 } else { step + 1 };
            active = true;
            match step {
                0 => self.as_mut().flush(work.reborrow(), driver),
                1 if X::COUNT == 5 => {
                    if let Some(side) = X::SIDE {
                        X::poll::<true>(self.as_mut(), side, work.reborrow(), driver);
                    }
                    if let Some(cancel) = <Self as opens::Phase<'d>>::CANCEL {
                        opens::Phase::cancel(self.as_mut(), cancel, work.reborrow());
                    }
                }
                index if index == X::COUNT - 3 => {
                    if let Some(side) = X::SIDE {
                        X::poll::<false>(self.as_mut(), side, work.reborrow(), driver);
                    }
                    if self.as_mut().retry_ready(driver.context()).is_ready() {
                        let source = self.as_mut().poll_dials(work.reborrow(), driver.context());
                        self.as_mut().flush_recv(work.reborrow(), driver);
                        if matches!(source, dial::Source::Idle) {
                            let this = self.as_mut().project();
                            if this.links.pool.slab.pending() != 0
                                || Runtime::is_ready(&this.links.pool.runtime)
                            {
                                self.as_mut().defer_retry(driver.driver_ref().clock().now());
                            } else {
                                self.as_mut().project().drive.as_mut().reset_retry();
                            }
                        }
                    }
                }
                index if index == X::COUNT - 2 => {
                    turn::poll(self.as_mut(), work.reborrow(), driver)
                }
                _ => self
                    .as_ref()
                    .project_ref()
                    .links
                    .pool
                    .egress
                    .lanes
                    .pool
                    .credit
                    .maintain(driver.context().region_token(), work.reborrow().maint()),
            }
        }
    }

    pub(in crate::client) fn socket(
        self: pin::Pin<&mut Self>,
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
        use dope_core::io::event::net::socket::Failure;
        let this = self.project();
        let liveness::Links {
            pool,
            addresses: peers,
            ..
        } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let state = this.state;
        let target = this.drive.target();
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
                let addr = peers.prepared(&slot.control);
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

    pub(in crate::client) fn try_connect<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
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
        let this = self.project();
        let liveness::Links {
            pool,
            addresses: peers,
            ..
        } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let state = this.state;
        let target = this.drive.target();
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
        match change::raw::connected(&mut slot.control.engine.establish, done.get()) {
            setup::Completion::Stale => return Err(done),
            setup::Completion::Failed(error) => {
                state
                    .liveness
                    .cancel(&slot.control, target, deadline::Kind::Connect);
                let owner = slot.state.owner.attempt();
                let cause = match error {
                    Connect::Option(error) => event::ConnectError::Option(error),
                    Connect::Connect(error) => event::ConnectError::Connect(error),
                };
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
                return Ok(());
            }
            setup::Completion::Cancelled => {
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
            setup::Completion::Ready if closing => {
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
            setup::Completion::Ready => {}
        }
        let slot = &mut **resident.get_mut();
        state
            .liveness
            .cancel(&slot.control, target, deadline::Kind::Connect);
        let owner = slot.state.owner.attempt();
        if let Err(failure) = recv.rearm.submit(slot, flights, driver.context()) {
            <N::Failure as fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>>::fail(
                &mut state.controller,
                &mut state.app,
                owner,
                event::ConnectError::Admission(failure),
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
            return Ok(());
        }
        phase::connected(
            state,
            target,
            resident,
            recv,
            peers,
            this.drive.as_ref().get_ref(),
            owner,
            now,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        );
        Ok(())
    }

    pub(in crate::client::conn::engine) fn poll_dials(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> dial::Source
    where
        Machine<'w, 'd, ID, N, S, E, X, F>: opens::Phase<'d>,
    {
        let now = driver.driver_ref().clock().now();
        let mut this = self;
        if !this.as_ref().project_ref().state.shutdown.is_open() {
            return dial::Source::Idle;
        }
        let mut woke = {
            let target = this.as_ref().get_ref().drive.target();
            let wake = wake::Waker::from(target);
            this.as_mut()
                .project()
                .drive
                .as_mut()
                .poll_backoff(now, wake)
                .is_ready()
        };
        if !this.as_ref().project_ref().state.controller.is_pending() && !woke {
            return dial::Source::Idle;
        }
        let cap = this.as_ref().project_ref().links.primary;
        for _ in 0..cap.entries().get() {
            use opens::Step;
            let Some(lease) = turn.reborrow().maint().lease() else {
                let target = this.as_ref().get_ref().drive.target();
                if woke {
                    this.as_mut()
                        .project()
                        .drive
                        .as_mut()
                        .arm_backoff(now.into(), target.into());
                }
                if woke || this.as_ref().project_ref().state.controller.is_pending() {
                    target.wake();
                }
                return dial::Source::Deferred;
            };
            match opens::Phase::poll(this.as_mut(), now, driver) {
                Step::Continue => {
                    let () = lease.into_parts().1;
                    woke = false;
                }
                Step::Stop => {
                    let () = lease.into_parts().1;
                    return dial::Source::Idle;
                }
                Step::Retry => {
                    let () = lease.into_parts().1;
                    return this.defer_retry(now);
                }
                Step::Backoff(at) => {
                    let () = lease.into_parts().1;
                    let target = this.as_ref().get_ref().drive.target();
                    let wake = wake::Waker::from(target);
                    this.as_mut().project().drive.as_mut().arm_backoff(at, wake);
                    break;
                }
                Step::Idle => break,
            }
        }
        dial::Source::Idle
    }

    pub(in crate::client) fn retry_ready(
        mut self: pin::Pin<&mut Self>,
        driver: &mut driver::Local<'d>,
    ) -> task::Poll<()> {
        if !self.as_ref().project_ref().drive.has_retry() {
            return task::Poll::Ready(());
        }
        let now = driver.driver_ref().clock().now();
        let target = self.as_ref().get_ref().drive.target();
        let wake = wake::Waker::from(target);
        self.as_mut().project().drive.as_mut().poll_retry(now, wake)
    }

    pub(in crate::client) fn defer_retry(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
    ) -> dial::Source {
        let target = self.as_ref().get_ref().drive.target();
        let wake = wake::Waker::from(target);
        self.as_mut()
            .project()
            .drive
            .as_mut()
            .defer_retry(now, wake);
        dial::Source::Deferred
    }

    pub(in crate::client) fn flush(
        self: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        let this = self.project();
        let state = this.state;
        let target = this.drive.target();
        let Some((mut round, flights, egress, runtime, pending)) =
            pending::Round::new(&mut *this.links.pool)
        else {
            return;
        };
        'round: while let Some((mut resident, mut recv)) = round.next(turn.reborrow().maint()) {
            let key = recv.rearm.key();
            if let Some(request) = N::Requests::ENABLED
                && resident.get().state.work.has_drain()
            {
                let (_, queue) = egress.lanes.bind_mut(key);
                N::Requests::drain::<E, X>(
                    request,
                    &mut state.app,
                    &mut **resident.get_mut(),
                    pending.bound(key),
                    queue,
                    &mut state.liveness,
                    target,
                    turn.reborrow(),
                    driver.context(),
                );
            }
            let reason = if resident.get().demand() == types::Demand::Discard {
                Some(
                    resident
                        .get()
                        .state
                        .closing
                        .reason()
                        .unwrap_or(Reason::Transport),
                )
            } else {
                'resume: {
                    if !<N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::RESUMABLE
                        || !resident.get().state.work.has_next()
                    {
                        break 'resume;
                    }
                    let Some(permit) = turn.reborrow().app().permit() else {
                        pending.bound(key).wake();
                        break 'resume;
                    };
                    let conn = &mut **resident.get_mut();
                    conn.state.work.clear_next();
                    if matches!(
                        conn.state.closing.status(),
                        conn::CloseStatus::Closing(
                            conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                            _
                        ),
                    ) {
                        break 'resume;
                    }
                    let id = conn::Id::from_key(key);
                    let ready = conn.control.io().wake_target();
                    let Some(active) = &mut conn.state.phase else {
                        conn.state.work.request_next();
                        break 'resume;
                    };
                    let (_, queue) = egress.lanes.bind_mut(key);
                    let queued = recv.storage.has_queued();
                    let done = <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::resume(
                        &mut state.app,
                        &state.ingress,
                        &mut active.conn,
                        &mut conn.control,
                        &mut conn.state.closing,
                        &mut conn.state.work,
                        &mut recv.rearm,
                        pending.bound(key),
                        queued,
                        turn.reborrow().app(),
                        permit,
                        id,
                        ready,
                        queue,
                        driver.context(),
                    );
                    let urgency = take_urgency(&mut conn.control, &mut conn.state.closing);
                    conn.state.work.resumed();
                    let outcome = match done {
                        Err(cause) => receive::Outcome::Failed(cause),
                        Ok(()) if conn.state.closing.is_closing() => receive::Outcome::CloseAfter,
                        Ok(()) => receive::Outcome::Continue,
                    };
                    let paused = matches!(outcome, receive::Outcome::Continue)
                        && matches!(
                            <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::input(
                                &active.conn,
                                false,
                            ),
                            session::Input::Yield | session::Input::Blocked,
                        );
                    let Some(pair) = after_app(
                        state,
                        target,
                        resident,
                        recv,
                        urgency,
                        &outcome,
                        queued,
                        flights,
                        egress,
                        runtime,
                        pending,
                        turn.reborrow(),
                        driver,
                    ) else {
                        continue 'round;
                    };
                    (resident, recv) = pair;
                    if paused {
                        break 'resume;
                    }
                    let reason = match outcome {
                        receive::Outcome::Continue => {
                            close::ready(&state.app, &**resident.get(), driver.context())
                        }
                        receive::Outcome::Failed(error) => {
                            let rule = Directive::cut_retry(error.into());
                            let conn = &mut **resident.get_mut();
                            let claimed =
                                closing::Closing::apply(conn.state.closing.state.get_mut(), rule)
                                    .phase
                                    == conn::ClosePhase::Claimed;
                            if matches!(
                                conn.state.closing.take_urgency(),
                                claim::Urgency::Immediate
                            ) {
                                conn.control.discard();
                            }
                            if claimed { None } else { Some(rule.reason()) }
                        }
                        receive::Outcome::CloseAfter => {
                            resident.get_mut().close_after();
                            close::ready(&state.app, &**resident.get(), driver.context())
                        }
                    };
                    if let Some(reason) = reason {
                        let Some(pair) = close::close_entry::<true, _, _, _, _, _, _>(
                            state,
                            target,
                            resident,
                            recv,
                            reason,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn.reborrow(),
                            driver,
                        ) else {
                            continue 'round;
                        };
                        (resident, recv) = pair;
                    }
                }
                let conn = &**resident.get();
                match conn.demand() {
                    types::Demand::Terminal if !conn.state.work.has_next() => {
                        N::Requests::finish::<S, E, X>(
                            &mut state.app,
                            &mut state.controller,
                            &mut **resident.get_mut(),
                            flights,
                            pending.bound(key),
                            &mut state.liveness,
                            target,
                            driver.context(),
                        );
                        None
                    }
                    types::Demand::Barrier | types::Demand::Terminal => None,
                    demand => {
                        let status = conn.send_status();
                        let queued = {
                            let (_, queue) = egress.lanes.bind_mut(key);
                            matches!(queue.pending(), egress::Pending::Present)
                        };
                        if demand == types::Demand::Continue
                            && !status.is_inflight()
                            && (status.retention() == Retention::Held
                                || (!status.is_waiting() && (queued || status.is_closing()))
                                || pending.bound(key).has_capacity())
                        {
                            let queued = recv.storage.has_queued();
                            let (lane, queue) = egress.lanes.bind_mut(key);
                            <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit::<
                                false,
                                false,
                                S,
                                E,
                                X,
                            >(
                                &mut state.app,
                                &mut state.controller,
                                &mut **resident.get_mut(),
                                pending.bound(key),
                                queue,
                                lane,
                                &egress.flights,
                                flights,
                                &mut state.liveness,
                                target,
                                queued,
                                turn.reborrow(),
                                driver.context(),
                            );
                            if let Some(reason) =
                                close::ready(&state.app, &**resident.get(), driver.context())
                            {
                                drop(close::close_entry::<true, _, _, _, _, _, _>(
                                    state,
                                    target,
                                    resident,
                                    recv,
                                    reason,
                                    flights,
                                    egress,
                                    runtime,
                                    pending,
                                    turn.reborrow(),
                                    driver,
                                ));
                            }
                            continue;
                        }
                        if queued
                            || status.is_inflight()
                            || status.retention() != Retention::Clear
                            || status.is_closing()
                            || status.is_waiting()
                            || conn.state.work.has_next()
                            || conn.control.terminal.kind().is_some()
                        {
                            None
                        } else {
                            match conn.state.closing.reason() {
                                Some(Reason::Remote)
                                    if demand == types::Demand::Continue
                                        && conn.io().is_draining() =>
                                {
                                    None
                                }
                                reason => reason,
                            }
                        }
                    }
                }
            };
            let reason = match reason {
                Some(reason) => Some(reason),
                None => close::ready(&state.app, &**resident.get(), driver.context()),
            };
            if let Some(reason) = reason {
                drop(close::close_entry::<true, _, _, _, _, _, _>(
                    state,
                    target,
                    resident,
                    recv,
                    reason,
                    flights,
                    egress,
                    runtime,
                    pending,
                    turn.reborrow(),
                    driver,
                ));
            }
        }
    }

    pub(in crate::client) fn complete<'machine, 'turn, 'driver>(
        self: pin::Pin<&'machine mut Self>,
        token: route::Erased<'d, kind::Send, impl route::Selection>,
        result: Result<Len, Errno>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    {
        use crate::client::conn::engine::transfer::send::Policy;
        use crate::network::conn::pool::send;
        let this = self.project();
        let liveness::Links { pool, .. } = this.links;
        let pool::Connections {
            keys,
            flights,
            slab,
            egress,
            runtime,
            pending,
        } = &mut **pool;
        let state = this.state;
        let target = this.drive.target();
        let key = match keys.parse(token) {
            Ok(parsed) => parsed.connection(),
            Err(_) => return,
        };
        let (mut resident, recv) = match slab.try_entry(key) {
            Ok(pair) => pair,
            Err(_) => return,
        };
        let reason = {
            let (lane, queue) = egress.lanes.bind_mut(key);
            let (outcome, space) = {
                let conn = &mut **resident.get_mut();
                let control = &mut conn.control;
                let Some(active) = control.engine.active.occupied() else {
                    return;
                };
                if !active.get().matches(token) {
                    return;
                }
                let (active, vacant) = active.take();
                if let Some(rule) = state.app.take_close(conn::Id::from_key(key)) {
                    control.engine.establish.ready_handle().target().wake();
                    closing::Closing::apply(conn.state.closing.state.get_mut(), rule);
                    if matches!(conn.state.closing.take_urgency(), claim::Urgency::Immediate) {
                        control.engine.lifecycle.discard(
                            &mut control.engine.recv,
                            &mut control.terminal,
                            control.engine.establish.ready_handle(),
                        );
                    }
                }
                drop(vacant);
                // SAFETY: this resident still owns the slot just taken. The close update
                // touches only state, lifecycle, receive, terminal and ready.
                unsafe {
                    send::raw::complete(
                        control,
                        flights,
                        lane,
                        active.retire(),
                        result,
                        driver.context(),
                    )
                }
            };
            if matches!(outcome, SendOutcome::Queued)
                && let Some(lease) = lane.take()
            {
                // SAFETY: complete_send validated this lane's terminal native prefix.
                let (head, mut bytes) = unsafe { lease.release() };
                let mut cursor = Some(head);
                let (native, region) = driver.context().regions_mut();
                let account = credit::Lane::new(queue).account();
                while let Some(body) = queue.acknowledge(account, &mut cursor, &mut bytes, native) {
                    let mut body = ManuallyDrop::new(body);
                    let (payload, _) = body.get_mut();
                    let backing =
                        unsafe { &mut *ptr::from_mut(payload).cast::<MaybeUninit<N::Send>>() };
                    let payload = unsafe { slot::raw::Vacant::new(backing).assume_init() };
                    state.app.settled(conn::Id::from_key(key), payload, region);
                }
            }
            pending
                .bound(key)
                .wait_send(resident.get().send_status().is_waiting());
            Reserve::<E::Wire>::release::<ID>(space, runtime);
            if space == Availability::Released {
                pending.release_send();
            }
            match outcome {
                SendOutcome::Terminal | SendOutcome::Queued | SendOutcome::WriteShutdown => {
                    let terminal = matches!(outcome, SendOutcome::Terminal);
                    let slot = &mut **resident.get_mut();
                    if (terminal || slot.state.phase.is_some())
                        && !matches!(
                            slot.state.closing.status(),
                            conn::CloseStatus::Closing(
                                conn::ClosePhase::Finalized | conn::ClosePhase::Claimed,
                                _
                            ),
                        )
                    {
                        if slot.state.work.has_requests() && !terminal {
                            state.liveness.arm_after(
                                &slot.control,
                                target,
                                deadline::Fixed::Send,
                                driver.driver_ref().clock().now(),
                                <E::Timing as timing::Policy>::SEND_DEADLINE,
                            );
                        } else {
                            state
                                .liveness
                                .cancel(&slot.control, target, deadline::Kind::Send);
                        }
                    }
                    if terminal {
                        <N::Requests as Policy<'w, 'd, E::Wire, ID, N>>::finish::<S, E, X>(
                            &mut state.app,
                            &mut state.controller,
                            slot,
                            flights,
                            pending.bound(key),
                            &mut state.liveness,
                            target,
                            driver.context(),
                        );
                    } else {
                        let queued = recv.storage.has_queued();
                        <N::Requests as Policy<'w, 'd, E::Wire, ID, N>>::submit::<
                            true,
                            true,
                            S,
                            E,
                            X,
                        >(
                            &mut state.app,
                            &mut state.controller,
                            slot,
                            pending.bound(key),
                            queue,
                            lane,
                            &egress.flights,
                            flights,
                            &mut state.liveness,
                            target,
                            queued,
                            turn.reborrow(),
                            driver.context(),
                        );
                    }
                    close::ready(&state.app, slot, driver.context())
                }
                SendOutcome::Rejected { failure } => {
                    let slot = &mut **resident.get_mut();
                    conn::Closing::record(
                        &mut slot.state.closing.transmit,
                        &mut slot.state.closing.transmit_pending,
                        conn::Transmit::Rejected(failure),
                    );
                    let error = state
                        .controller
                        .rejected(slot.state.owner.attempt(), failure.into_error());
                    let rule = Directive::from_submit(error);
                    closing::Closing::apply(slot.state.closing.state.get_mut(), rule);
                    Some(rule.reason())
                }
                SendOutcome::Failed { failure } => {
                    let close = &mut resident.get_mut().state.closing;
                    conn::Closing::record(
                        &mut close.transmit,
                        &mut close.transmit_pending,
                        conn::Transmit::Io(failure),
                    );
                    Some(Reason::Transport)
                }
                SendOutcome::Invalid { error } => {
                    let close = &mut resident.get_mut().state.closing;
                    conn::Closing::record(
                        &mut close.transmit,
                        &mut close.transmit_pending,
                        conn::Transmit::Invalid(error),
                    );
                    Some(Reason::Transport)
                }
                SendOutcome::Direct { .. } | SendOutcome::DirectClosed => {
                    resident.get_mut().discard();
                    Some(Reason::Transport)
                }
                SendOutcome::Close => Some(Reason::Transport),
                SendOutcome::Pending => return,
            }
        };
        if let Some(reason) = reason {
            drop(close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            ));
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, N, R, I, E, const ENDPOINTS: usize, H>
    Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS>,
        E,
        side::Disabled,
        H,
    >
where
    N: session::Parser<'w, 'd, E::Wire, ID>,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    I: Eq,
    R: sync::Policy,
{
    pub fn discover<D: discover::Output + discover::RefreshAt<'d>, O>(
        self,
        lookup: D,
        watch: O,
        at: clock::Moment<'d>,
    ) -> Machine<
        'w,
        'd,
        ID,
        N,
        service::Pool<
            'd,
            ID,
            <E as env::Spec>::Transport,
            R,
            I,
            ENDPOINTS,
            discover::Refreshing<'d, D, O>,
        >,
        E,
        side::Disabled,
        H,
    > {
        let Self {
            links,
            state,
            drive,
            discovery: (),
        } = self;
        let State {
            liveness,
            app,
            failure,
            ingress,
            controller: ctl,
            side,
            shutdown,
            connection_lifetime: ttl,
        } = state;
        Machine {
            links,
            state: State {
                liveness,
                app,
                failure,
                ingress,
                controller: ctl.bind(),
                side,
                shutdown,
                connection_lifetime: ttl,
            },
            drive,
            discovery: discover::Refreshing::new(lookup, watch, at),
        }
    }
}

impl<'w, 'd: 'w, ID, N, S, E, X, F>
    Consumer<'d, ID, (input::Retained, publication::Receipt<E::Wire, N::Receipt>)>
    for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, input::Ingress<E::Wire, Owned>>,
{
    fn data<'event, K: route::Selection>(
        self: pin::Pin<&mut Self>,
        member: Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, kind::Recv, Item<crate::Received<'d>>>,
            K,
        >,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, K>> {
        let (token, flow, bytes) = member.consume();
        let this = self.project();
        let pool = &mut *this.links.pool;
        let state = this.state;
        let target = this.drive.target();
        let Ok(key) = pool.keys.parse(token) else {
            drop(bytes);
            return ControlFlow::Continue(());
        };
        let Ok((mut resident, recv)) = pool.slab.try_entry(key.connection()) else {
            drop(bytes);
            return ControlFlow::Continue(());
        };
        let arm = match reserve::observe(&mut resident.get_mut().control, token.erase_route(), flow)
        {
            Ok(arm) => arm,
            Err(cause) => {
                drop(bytes);
                let done = Err(cause);
                let _ = finish(
                    state,
                    target,
                    resident,
                    recv,
                    done,
                    &pool.flights,
                    &mut pool.egress,
                    &mut pool.runtime,
                    &pool.pending,
                    turn,
                    driver,
                );
                return ControlFlow::Continue(());
            }
        };
        let receipt = match &resident.get().state.phase {
            Some(active) => {
                <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Publication::observe::<
                    E::Wire,
                    ID,
                    N,
                >(
                    &state.app,
                    conn::Id::from_key(recv.rearm.key()),
                    &active.conn.conn_state,
                    driver.context().region_token(),
                )
            }
            None => Default::default(),
        };
        receiver::read::<true, ID, N, S, E, X, F>(
            state,
            target,
            resident,
            recv,
            bytes,
            receipt,
            arm,
            &pool.flights,
            &mut pool.egress,
            &mut pool.runtime,
            &pool.pending,
            turn,
            driver,
        );
        ControlFlow::Continue(())
    }

    fn resume(
        mut self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let Ok(ready) = self.as_mut().project().links.pool.resume_recv(target) else {
            return;
        };
        let key = pool::Key::from_target(target);
        let mut first = true;
        loop {
            let this = self.as_mut().project();
            let pool = &mut *this.links.pool;
            let state = this.state;
            let target = this.drive.target();
            let Ok((resident, mut recv)) = pool.slab.try_entry(key) else {
                break;
            };
            let control = &resident.get().control;
            if !control.terminal.has_eof()
                && !(control.engine.recv.is_paused() && !control.terminal.is_read_done())
                && let Some(front) = recv.storage.prepare_pop()
            {
                if !first && turn.app().permit().is_none() {
                    driver.driver_ref().ready().activate(ready);
                    break;
                }
                let item = front.pop();
                first = false;
                match item {
                    event::Completion::Data(data) => {
                        let arm = match reserve::replay(&resident.get().control) {
                            Ok(arm) => arm,
                            Err(cause) => {
                                drop(data);
                                let done = Err(cause);
                                let _ = finish(
                                    state,
                                    target,
                                    resident,
                                    recv,
                                    done,
                                    &pool.flights,
                                    &mut pool.egress,
                                    &mut pool.runtime,
                                    &pool.pending,
                                    turn,
                                    driver,
                                );
                                continue;
                            }
                        };
                        let (bytes, receipt) = data.into_parts();
                        let mut backing = MaybeUninit::uninit();
                        let bytes = slot::raw::Vacant::new(&mut backing).insert(bytes);
                        receiver::read::<false, ID, N, S, E, X, F>(
                            state,
                            target,
                            resident,
                            recv,
                            bytes,
                            receipt,
                            arm,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Eof(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        receiver::control::<false, true, ID, N, S, E, X, F, _>(
                            state,
                            target,
                            resident,
                            recv,
                            value,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Cancelled(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        receiver::control::<false, false, ID, N, S, E, X, F, _>(
                            state,
                            target,
                            resident,
                            recv,
                            value,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Failed(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        receiver::control::<false, false, ID, N, S, E, X, F, _>(
                            state,
                            target,
                            resident,
                            recv,
                            value,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Starved(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        receiver::control::<false, false, ID, N, S, E, X, F, _>(
                            state,
                            target,
                            resident,
                            recv,
                            value,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                    }
                    event::Completion::Exhausted(value) => {
                        let mut backing = MaybeUninit::uninit();
                        let value = slot::raw::Vacant::new(&mut backing).insert(value);
                        receiver::control::<false, false, ID, N, S, E, X, F, _>(
                            state,
                            target,
                            resident,
                            recv,
                            value,
                            &pool.flights,
                            &mut pool.egress,
                            &mut pool.runtime,
                            &pool.pending,
                            turn,
                            driver,
                        );
                    }
                }
                continue;
            }
            if resident.get().control.terminal.is_pending() {
                let done = Err(event::Disposition::Control(event::ControlRecv::NoChunk));
                if let ControlFlow::Continue(()) = finish(
                    state,
                    target,
                    resident,
                    recv,
                    done,
                    &pool.flights,
                    &mut pool.egress,
                    &mut pool.runtime,
                    &pool.pending,
                    turn,
                    driver,
                ) {
                    first = false;
                    continue;
                }
            }
            break;
        }
        self.flush_recv(turn, driver);
    }
}

fn take_urgency<'w, 'd: 'w, ID: Identity + 'w, W: wire::Spec + 'w>(
    control: &mut types::Control<'w, 'd, ID, W>,
    closing: &mut conn::Closing,
) -> claim::Urgency {
    let urgency = closing.take_urgency();
    if matches!(urgency, claim::Urgency::Immediate) {
        control.discard();
    }
    urgency
}

fn after_app<'a, 'w, 'd: 'w, ID, N, S, E, X, F>(
    state: &mut State<'w, 'd, ID, N, S, E, X, F>,
    target: ready::Target<'d>,
    mut resident: Resident<'a, 'w, 'd, ID, N, E::Wire>,
    recv: Receive<'a, 'w, 'd, ID, N, E::Wire>,
    urgency: claim::Urgency,
    outcome: &receive::Outcome,
    queued: bool,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        N::Send,
        (),
        { client::IOV_CAP },
        demand::Fallible,
        Option<Lease<'d, { client::IOV_CAP }>>,
    >,
    runtime: &mut <E::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Option<(
    Resident<'a, 'w, 'd, ID, N, E::Wire>,
    Receive<'a, 'w, 'd, ID, N, E::Wire>,
)>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
{
    if matches!(urgency, claim::Urgency::Deferred)
        && !matches!(outcome, receive::Outcome::Failed(_))
    {
        let key = recv.rearm.key();
        let (lane, queue) = egress.lanes.bind_mut(key);
        <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit::<false, false, S, E, X>(
            &mut state.app,
            &mut state.controller,
            &mut **resident.get_mut(),
            pending.bound(key),
            queue,
            lane,
            &egress.flights,
            flights,
            &mut state.liveness,
            target,
            queued,
            turn.reborrow(),
            driver.context(),
        );
        if let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context()) {
            return close::close_entry::<true, _, _, _, _, _, _>(
                state, target, resident, recv, reason, flights, egress, runtime, pending, turn,
                driver,
            );
        }
    }
    Some((resident, recv))
}

impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::Layout<'d> for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the engine retains each admitted primary and side operation through final completion.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::App<'d>
    for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
    N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
    S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    N: app::Connected<'w, 'd, E::Wire, ID, S::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    X: Complete<'w, 'd, ID, N, S, E, F>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, input::Ingress<E::Wire, Owned>>,
    Self: Cycle<'d>
        + shutdown::Drain<'d>
        + opens::Phase<'d>
        + Consumer<'d, ID, (input::Retained, publication::Receipt<E::Wire, N::Receipt>)>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        if S::WAKE_ON_INSTALL {
            app.as_ref().get_ref().drive.activate();
        }
    }

    unsafe fn park<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.as_ref().get_ref().state.shutdown.is_open()
            && let Some(proof) = Self::PREPARE
        {
            Cycle::prepare(
                app.as_mut(),
                turn.reborrow(),
                driver.context().state_token(),
                proof,
            );
        }
        shutdown::Drain::drain(app.as_mut(), turn.reborrow(), &mut *driver);
        app.as_mut()
            .project()
            .state
            .app
            .park(turn.reborrow().app(), driver.context().regions_mut());
        app.as_mut().run(turn.reborrow(), &mut *driver, false);
        app.flush_recv(turn, driver);
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        shutdown::Drain::begin(app.as_mut());
        shutdown::Drain::drain(app, turn, &mut *driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let this = app.project();
        if let Some(side) = X::SIDE {
            X::finish(&this.state.side, side, &mut this.state.liveness, finish);
        }
        this.links.finish(this.state, finish);
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let cycle = if STOP {
            ControlFlow::Continue(())
        } else {
            if Cycle::is_retiring(app) {
                return ControlFlow::Break(());
            }
            let cycle = Cycle::wait(app, &view.regions().1, waits.as_deref_mut());
            if cycle.is_break() {
                waits = None;
            }
            cycle
        };
        let this = app.project_ref();
        let state = this.state;
        if STOP && state.shutdown.is_draining() {
            return ControlFlow::Break(());
        }
        if !this.links.pool.pending.is_empty()
            || (this.links.pool.pending.has_waiting()
                && <E::Wire as wire::Spec>::has_send_capacity(&this.links.pool.runtime))
            || this.links.pool.slab.pending() != 0
            || Runtime::is_ready(&this.links.pool.runtime)
            || this.links.pool.egress.lanes.pool.credit.has_work()
            || X::is_runnable(&state.side, &state.liveness)
            || (state.shutdown.is_open() && state.controller.is_runnable(&this.drive.retry))
        {
            return ControlFlow::Break(());
        }
        let io =
            waits.is_some() && (!this.links.pool.slab.is_empty() || X::has_io(&state.liveness));
        state
            .app
            .progress(&view.regions().0, view.clock(), waits.as_deref_mut())?;
        if io && let Some(waits) = waits {
            waits.event(view.regions().0.proof());
        }
        cycle
    }

    fn dispatch<'event>(
        mut this: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        match event.select() {
            Selected::RecvData(member) => {
                <Self as Consumer<
                    'd,
                    ID,
                    (input::Retained, publication::Receipt<E::Wire, N::Receipt>),
                >>::data(this.as_mut(), member, turn.reborrow(), &mut *driver)?;
            }
            Selected::RecvEof(member) => {
                this.as_mut()
                    .receive_ctrl::<true, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvCancelled(member) => {
                this.as_mut()
                    .receive_ctrl::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvExhausted(member) => {
                this.as_mut()
                    .receive_ctrl::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvStarved(member) => {
                this.as_mut()
                    .receive_ctrl::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::RecvFailed(member) => {
                this.as_mut()
                    .receive_ctrl::<false, _, _>(member, turn.reborrow(), &mut *driver)
            }
            Selected::Send(member) => {
                if let Err(member) =
                    Complete::send(this.as_mut(), member, turn.reborrow(), &mut *driver)
                {
                    return ControlFlow::Break(member.dispatch());
                }
            }
            Selected::Socket(member) => {
                Complete::socket(
                    this.as_mut(),
                    member.into_slot(),
                    turn.reborrow(),
                    &mut *driver,
                );
            }
            Selected::Connect(member) => {
                if let Err(member) =
                    Complete::connect(this.as_mut(), member, turn.reborrow(), &mut *driver)
                {
                    return ControlFlow::Break(member.dispatch());
                }
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        this.as_mut().flush_recv(turn.reborrow(), driver);
        Complete::flush(this, turn, &mut *driver);
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        <Self as Consumer<
            'd,
            ID,
            (
                input::Retained,
                publication::Receipt<E::Wire, N::Receipt>,
            ),
        >>::resume(app.as_mut(), target, turn.reborrow(), driver);
        {
            let this = app.as_mut().project();
            let pool = &mut *this.links.pool;
            let state = this.state;
            let wake = this.drive.target();
            let key = pool::Key::from_target(target);
            if let Ok((mut resident, recv)) = pool.slab.try_entry(key) {
                let slot = &mut **resident.get_mut();
                if let Some(active) = &mut slot.state.phase
                    && <N::Continuation as resume::Mode<'w, 'd, E::Wire, N, ID>>::wake(
                        &mut active.conn,
                    )
                    && !slot.io().is_closing()
                {
                    slot.state.work.request_next();
                }
                pool.pending.bound(key).wake();
                let queued = recv.storage.has_queued();
                let (lane, queue) = pool.egress.lanes.bind_mut(key);
                <N::Requests as send::Policy<'w, 'd, E::Wire, ID, N>>::submit::<false, true, S, E, X>(
                    &mut state.app,
                    &mut state.controller,
                    slot,
                    pool.pending.bound(key),
                    queue,
                    lane,
                    &pool.egress.flights,
                    &pool.flights,
                    &mut state.liveness,
                    wake,
                    queued,
                    turn.reborrow(),
                    driver.context(),
                );
                if let Some(reason) = close::ready(&state.app, &**resident.get(), driver.context())
                {
                    drop(close::close_entry::<true, _, _, _, _, _, _>(
                        state,
                        wake,
                        resident,
                        recv,
                        reason,
                        &pool.flights,
                        &mut pool.egress,
                        &mut pool.runtime,
                        &pool.pending,
                        turn.reborrow(),
                        driver,
                    ));
                }
            }
        }
        app.run(turn, driver, true);
        ControlFlow::Break(())
    }
}

pub(crate) struct Drive<'d, ID: Identity> {
    backoff: timer::Alarm<'d>,
    pub(in crate::client::conn::engine) retry: timer::Alarm<'d>,
    attempts: Attempts,
    phase: u8,
    slot: ready::Slot<'d, ID>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::client) struct Attempts(u8);

impl Attempts {
    pub(in crate::client) const INITIAL: Self = Self(0);
    const MAX_SHIFT: u8 = 10;

    pub(in crate::client) const fn retry_millis(self) -> u64 {
        1_u64 << self.0 as u32
    }

    /// Advances this attempt count and returns the exact retry instant it schedules.
    pub(in crate::client) fn defer<'d>(&mut self, now: clock::Moment<'d>) -> clock::Deadline<'d> {
        let at = now.clamp_add(time::Duration::from_millis(self.retry_millis()));
        self.advance();
        at
    }

    pub(in crate::client) fn advance(&mut self) {
        if self.0 < Self::MAX_SHIFT {
            self.0 += 1;
        }
    }
}

impl<'d, ID: Identity> Drive<'d, ID> {
    pub(in crate::client::conn::engine) fn new(
        timer: timer::Timer<'d>,
        slot: ready::Slot<'d, ID>,
    ) -> Result<Self, timer::Exhausted> {
        Ok(Self {
            backoff: timer.try_alarm()?,
            retry: timer.try_alarm()?,
            attempts: Attempts::INITIAL,
            phase: 0,
            slot,
        })
    }

    pub(in crate::client) fn target(&self) -> ready::Target<'d> {
        self.slot.target()
    }

    pub(crate) fn activate(&self) {
        self.slot.activate();
    }

    pub(in crate::client::conn::engine) fn poll_backoff(
        &mut self,
        now: clock::Moment<'d>,
        wake: wake::Waker<'d>,
    ) -> task::Poll<()> {
        self.backoff.poll(now, wake)
    }

    pub(in crate::client::conn::engine) fn arm_backoff(
        &mut self,
        deadline: clock::Deadline<'d>,
        wake: wake::Waker<'d>,
    ) {
        self.backoff.arm(deadline, wake);
    }

    pub(in crate::client::conn::engine) fn has_retry(&self) -> bool {
        self.retry.is_armed()
    }

    pub(in crate::client::conn::engine) fn poll_retry(
        &mut self,
        now: clock::Moment<'d>,
        wake: wake::Waker<'d>,
    ) -> task::Poll<()> {
        self.retry.poll(now, wake)
    }

    pub(in crate::client::conn::engine) fn defer_retry(
        &mut self,
        now: clock::Moment<'d>,
        wake: wake::Waker<'d>,
    ) {
        let at = self.attempts.defer(now);
        self.retry.arm(at, wake);
    }

    pub(in crate::client::conn::engine) fn reset_retry(&mut self) {
        self.attempts = Attempts::INITIAL;
    }

    pub(in crate::client::conn::engine) fn stop(&mut self) {
        self.backoff.clear();
        self.retry.clear();
    }
}

// SAFETY: stopped quiescence leaves neither primary nor side operations awaiting dispatch.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> lending::raw::Resume<'d>
    for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID>,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
    Self: executor::raw::App<'d>,
{
}

impl<'w, 'd: 'w, ID, N, S, E, X, F> lending::Root<'d> for Machine<'w, 'd, ID, N, S, E, X, F>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N: app::Application<'w, 'd, E::Wire, ID> + lending::Root<'d> + Unpin,
    N::Continuation: resume::Mode<'w, 'd, E::Wire, N, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    X: Mode<'d, ID>,
{
    type Provider = N::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(pin::Pin::new(&self.get_ref().state.app))
    }
}
