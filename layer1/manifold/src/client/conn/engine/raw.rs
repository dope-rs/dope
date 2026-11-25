use std::{ops::ControlFlow, pin};

use dope_core::driver::{
    route::{
        Identity, {self},
    },
    schedule::{self},
};
use crate::network::connection::pool;
use dope_runtime::executor;

use crate::{
    app::{
        Park,
        dispatch::{self, event},
        env,
        receive::ingress::{self},
    },
    client::{
        app, attempt,
        conn::{
            engine,
            engine::{
                drive::{self},
                liveness,
                ops::{close, fail},
                shutdown::{self},
                transfer::send,
            },
        },
        side::mode::Mode,
    },
};

// SAFETY: Engine drives every pinned primary connector through route quiescence.
unsafe impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> dispatch::raw::Manifold<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Lifecycle<'w, 'd, ID> + app::Scheduling<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    S::Install: dispatch::raw::Installs<'d, Self>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID> + liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    Self: shutdown::Drain<'d>
        + ingress::Policy<'w, 'd, ID>
        + drive::Run<'d>
        + event::Turn<'d, Access = dispatch::raw::Retained>
        + dispatch::raw::Activate<'d, ID, Access = dispatch::raw::Retained>
        + executor::raw::Finishes<'d, Self>,
{
    type Route = ID;
    type Dispatch = event::Timed<dispatch::raw::Retained>;
    type Install = S::Install;
    type Finish = Self;
    type Activate = dispatch::raw::Retained;
    type PrePark = dispatch::raw::Retained;
    type Shutdown = dispatch::raw::Retained;

    const COORDS: usize = 0;

    unsafe fn pre_park<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self> {
        shutdown::Drain::drain(self.as_mut(), turn.reborrow(), driver);
        {
            let this = self.as_mut().project();
            this.app.park(&mut Park::new(
                turn.reborrow().app(), (**driver).reborrow().into_regions(),
            ));
        }
        drive::Run::run(self.as_mut(), turn.reborrow(), driver, false);
        ingress::Policy::flush(self.as_mut(), turn, driver);
        self
    }

    fn shutdown<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self> {
        shutdown::Drain::begin(self.as_mut());
        shutdown::Drain::drain(self.as_mut(), turn, driver);
        self
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if STOP && this.shutdown.is_draining() {
            return ControlFlow::Break(());
        }
        if !this.links.pool.pending.is_empty()
            || (this.links.pool.pending.has_waiting()
                && <<A::Wire as crate::network::wire::Spec>::Send as crate::network::wire::send::Policy<A::Wire>>::has_capacity(&this.links.pool.runtime))
            || this.links.pool.slab.pending() != 0
            || crate::network::wire::open::Runtime::is_ready(&this.links.pool.runtime)
            || this.links.pool.egress.lanes.pool.credit.has_work()
            || X::is_runnable(this.side, &this.links.liveness)
            || (this.shutdown.is_open() && this.controller.is_runnable(&this.drive.retry))
        {
            return ControlFlow::Break(());
        }
        let io = state.is_some()
            && (!this.links.pool.slab.is_empty() || X::has_io(&this.links.liveness));
        this.app
            .progress(&view.regions().0, view.clock(), state.as_deref_mut())?;
        if io && let Some(waits) = state {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }
}

// SAFETY: stopped quiescence requires the primary pool and side I/O to be empty.
// Each connection retires its retained flights before leaving those owners.
unsafe impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> dispatch::raw::Resume<'d>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: Mode<'d, ID>,
    Self: dispatch::raw::Manifold<'d>,
{
}

// SAFETY: activations carry this engine's canonical installed route.
unsafe impl<'w, 'd: 'w, ID: Identity + 'd, A, S, E, X> dispatch::raw::Activate<'d, ID>
    for engine::Machine<'w, 'd, ID, A, S, E, X>
where
    A: app::Lifecycle<'w, 'd, ID>,
    A::Requests: send::Policy<'w, 'd, ID, A>,
    A::Continuation: liveness::Inspection<'d, ID, A>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    X: liveness::Schedule<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
    A::Failure: fail::Fail<'d, ID, A, S, E::Transport>,
    S::Error: attempt::Report<'d, ID, A>,
    S::Mode: close::Finalize<'d, ID, A, S, E::Transport>,
    Self: ingress::Policy<'w, 'd, ID, Input = A::Input, Wire = A::Wire>
        + drive::Run<'d>,
{
    type Access = dispatch::raw::Retained;

    unsafe fn activate<'turn>(
        mut self: pin::Pin<&mut Self>,
        target: route::Target<'d, ID>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Access>,
    ) {
        <Self as ingress::Policy<'w, 'd, ID>>::resume(
            self.as_mut(),
            target,
            turn.reborrow(),
            driver,
        );
        {
            let this = self.as_mut().project();
            let liveness::Links { pool, liveness, .. } = this.links;
            let connections = &mut **pool;
            let mut context = engine::Context {
                app: this.app,
                controller: this.controller,
                liveness,
                shutdown: this.shutdown,
                target: this.drive.target(),
            };
            let key = pool::Key::from_target(target);
            if let Ok((mut resident, recv)) = connections.slab.try_entry(key) {
                <A::Continuation as liveness::Inspection<'d, ID, A>>::wake(
                    context.app, &mut **resident.get_mut(),
                );
                connections.pending.bound(key).wake();
                drop(
                    <A::Requests as send::Policy<'w, 'd, ID, A>>::submit_entry::<false, true, S, E, X>(
                        &mut context, resident, recv, &connections.flights,
                        &mut connections.egress, &mut connections.runtime,
                        &connections.pending, turn.reborrow(), driver,
                    ),
                );
            }
        }
        drive::Run::run(self, turn, driver, true);
    }
}
