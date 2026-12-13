use crate::{
    app::{Maintain, Park, env},
    client::{
        app::{self, Stop as _},
        attempt,
        conn::engine::{
            Bundle, Machine, Peers, RecvStore,
            machine::cycle::Cycle,
            ops::{close, opens},
            shutdown::{self, state},
            transfer::{complete, send},
        },
        side::complete::Complete,
    },
    network::{
        conn::pool::recv::delivery,
        wire::{self, open::Runtime, receive::Policy},
    },
    service::bindings::failures::{self, end},
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        life::{self, finish::Finish},
        route::{self, Identity, kind::Any, table},
        schedule, settings,
    },
    executor::{self, session::Permit},
    io::event::{Dispatch, Selected},
};
use std::{ops::ControlFlow, pin};

// SAFETY: the engine retains each admitted primary and side operation through final completion.
unsafe impl<'w, 'd: 'w, ID, N, S, E, X, F> executor::raw::App<'d>
    for Machine<'w, 'd, Bundle<ID, N, S, E, X, F>>
where
    ID: Identity + 'd,
    E: env::Spec,
    E::Wire: wire::Spec + 'd,
    N::Requests: send::Policy<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    S: close::Finalize<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    N: app::Connected<'w, 'd, E::Wire, ID, <S as attempt::Contract<'d, ID>>::Receipt, S::Target>,
    S: attempt::Connected<
            'd,
            E::Transport,
            ID,
            <N as app::Application<'w, 'd, E::Wire, ID>>::Connect,
        >,
    X: Complete<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    F: failures::Source<N>,
    F::Sink: end::Sink<'w, 'd, E::Wire, ID>,
    <<E::Wire as wire::Spec>::Receive as Policy<E::Wire>>::Credit:
        delivery::Ownership<E::Wire, RecvStore<E::Wire>>,
    S: Cycle<'w, 'd, Bundle<ID, N, S, E, X, F>>,
    Self: shutdown::Drain<'d>,
    Peers<'w, 'd, Bundle<ID, N, S, E, X, F>>: opens::Phase<'d, ID>,
{
    type Access = Self;
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn install(app: pin::Pin<&mut Self>, _: life::Install<'_, 'd>) {
        if <S as attempt::Control<'d, E::Transport, ID>>::WAKE_ON_INSTALL {
            app.as_ref().get_ref().drive.activate();
        }
    }

    unsafe fn park<'app, 'driver, 'turn, 'i>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        if app.as_ref().get_ref().peers.state.shutdown.is_open()
            && let Some(proof) = <S as Cycle<'w, 'd, Bundle<ID, N, S, E, X, F>>>::PREPARE
        {
            let fields = app.as_mut().project();
            let peers = fields.peers;
            Cycle::prepare(
                &mut peers.state.controller,
                proof,
                fields.discovery,
                (&mut peers.links, &mut peers.state.app),
                &*fields.drive,
                turn.reborrow(),
                driver.context().state_token(),
            );
        }
        shutdown::Drain::drain(app.as_mut(), turn.reborrow(), &mut *driver);
        let mut fields = app.project();
        if let Some(owner) = fields.peers.state.app.maintenance() {
            owner.park(Park {
                work: turn.reborrow().app(),
                regions: driver.context().regions_mut(),
            });
        }
        fields
            .drive
            .run(fields.peers, turn.reborrow(), driver, false);
        fields.peers.flush_recv(turn, driver);
    }

    fn shutdown<'i>(
        mut app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if let state::Start::Started = app.as_mut().project().peers.state.shutdown.begin() {
            shutdown::Drain::stop(app.as_mut());
            if let Some(owner) = app.as_mut().control().session_mut().stopping() {
                owner.stop();
            }
        }
        shutdown::Drain::drain(app, turn, &mut *driver);
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let Peers { links, state } = app.project().peers;
        let side = X::SIDE;
        if let Some(side) = side {
            state.side.finish(side, &mut state.liveness, finish);
        }
        links.finish(&mut state.app, finish);
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = app.project_ref();
        let Peers { links, state } = this.peers;
        let cycle = if STOP {
            ControlFlow::Continue(())
        } else {
            let cycle = match <S as Cycle<'w, 'd, Bundle<ID, N, S, E, X, F>>>::PREPARE {
                Some(_) if state.controller.is_retiring() => return ControlFlow::Break(()),
                Some(proof) => Cycle::wait(
                    &state.controller,
                    proof,
                    this.discovery,
                    &view.regions().1,
                    waits.as_deref_mut(),
                ),
                None => ControlFlow::Continue(()),
            };
            if cycle.is_break() {
                waits = None;
            }
            cycle
        };
        let pool = &links.pool;
        if STOP && state.shutdown.is_draining() {
            return ControlFlow::Break(());
        }
        if !pool.is_send_idle()
            || pool.slab.pending() != 0
            || Runtime::is_ready(&pool.runtime)
            || pool.egress.lanes.has_work()
            || X::is_runnable(&state.side, &state.liveness)
            || (state.shutdown.is_open() && state.controller.is_runnable(&this.drive.retry))
        {
            return ControlFlow::Break(());
        }
        let io = waits.is_some() && (!pool.slab.is_empty() || X::has_io(&state.liveness));
        state
            .app
            .progress(&view.regions().0, view.clock(), waits.as_deref_mut())?;
        if io && let Some(waits) = waits {
            waits.event(view.regions().0.proof());
        }
        cycle
    }

    fn dispatch<'event, 'i>(
        this: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let fields = this.project();
        let drive = fields.drive;
        let peers = fields.peers;
        let primary = table::Capacity::from(peers.links.primary);
        let side = X::SIDE;
        let work = turn.reborrow();
        match event.select() {
            Selected::RecvData(m) => peers.data(drive.target(), m, work, driver),
            Selected::RecvEof(m) => peers.control(drive.target(), m, work, driver),
            Selected::RecvCancelled(m) => peers.control(drive.target(), m, work, driver),
            Selected::RecvStarved(m) => peers.control(drive.target(), m, work, driver),
            Selected::RecvExhausted(m) => peers.control(drive.target(), m, work, driver),
            Selected::RecvFailed(m) => peers.control(drive.target(), m, work, driver),
            Selected::Send(m) => {
                if let Some(side) = side
                    && !primary.contains(m.get().token().slot())
                {
                    let state = &mut peers.state;
                    if let Err(m) =
                        state
                            .side
                            .send(side, &mut state.liveness, drive.target(), m, driver)
                    {
                        return ControlFlow::Break(m.dispatch());
                    }
                } else {
                    let (token, result) = m.take_routed();
                    complete(peers, drive.target(), token, result, work, driver);
                }
            }
            Selected::Socket(m) => {
                let state = &mut peers.state;
                if let Some(side) = side
                    && !primary.contains(m.get().token().slot())
                {
                    state.side.socket(
                        side,
                        &mut state.liveness,
                        drive.target(),
                        m.into_slot(),
                        driver,
                    );
                } else {
                    peers
                        .links
                        .socket(state, drive.target(), m.into_slot(), work, driver);
                }
            }
            Selected::Connect(m) => {
                let state = &mut peers.state;
                let result = if let Some(side) = side
                    && !primary.contains(m.get().token().slot())
                {
                    state
                        .side
                        .connect(side, &mut state.liveness, drive.target(), m, driver)
                } else {
                    peers.links.try_connect(state, &drive, m, work, driver)
                };
                if let Err(m) = result {
                    return ControlFlow::Break(m.dispatch());
                }
            }
            other => return ControlFlow::Break(other.dispatch()),
        }
        peers.flush_recv(turn.reborrow(), driver);
        let state = &mut peers.state;
        let target = drive.target();
        if let Some(side) = side {
            state.side.resume(side, &mut state.liveness, target)
        }
        state.flush(&mut peers.links, target, turn, driver);
        ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn, 'i>(
        app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(target.slot(), target.epoch());
        let mut fields = app.project();
        fields
            .peers
            .activate(target, fields.drive.target(), turn.reborrow(), driver);
        fields.drive.run(fields.peers, turn, driver, true);
        ControlFlow::Break(())
    }
}
