use std::{ops::ControlFlow, pin};

use dope_core::driver::{route::Identity, schedule};
use dope_net::Transport;
use dope_runtime::executor;
use session::policy;

use crate::{
    app::{dispatch, env},
    client::{session, side},
    network::client::{Connector, cycle::Cycle},
    service::{discover, sync},
};

// SAFETY: every pinned lifecycle step is delegated to the engine that owns this
// connector's installation and quiescence.
unsafe impl<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX_CONNECTIONS: usize,
    N,
    R,
    I,
    E,
    const ENDPOINTS: usize,
    D,
    O,
> dispatch::raw::Manifold<'d>
    for Connector<'w, 'd, ID, MAX_CONNECTIONS, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Target<'d, ID, MAX_CONNECTIONS> + policy::Compatible<'w, 'd, E::Wire, ID>,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: Transport,
    I: Eq,
    R: sync::Policy,
    D: discover::Driver<'d>,
    Self: Cycle<'d>,
    super::Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, D::Feedback, side::Disabled>:
        dispatch::raw::Manifold<
                'd,
                Route = ID,
                PrePark = dispatch::raw::Retained,
                Shutdown = dispatch::raw::Retained,
            >,
{
    type Route = ID;
    type Dispatch = dispatch::raw::Projected<Self>;
    type Install = dispatch::raw::Omit;
    type Finish = dispatch::raw::Projected<Self>;
    type Activate = dispatch::raw::Projected<Self>;
    type PrePark = dispatch::raw::Retained;
    type Shutdown = dispatch::raw::Retained;

    const COORDS: usize =
        <<Self as dispatch::raw::Projection<'d>>::Inner as dispatch::raw::Manifold<'d>>::COORDS;

    unsafe fn pre_park<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::PrePark>,
    ) -> pin::Pin<&'a mut Self> {
        if self.as_ref().project_ref().engine.is_open() {
            Cycle::prepare(self.as_mut(), turn.reborrow(), driver.state_token());
        }
        // SAFETY: the pinned connector keeps its engine installed through this dispatch.
        unsafe { dispatch::raw::Manifold::pre_park(self.as_mut().project().engine, turn, driver) };
        self
    }

    fn shutdown<'a, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut dispatch::raw::Context<'_, 'd, Self::Shutdown>,
    ) -> pin::Pin<&'a mut Self> {
        dispatch::raw::Manifold::shutdown(self.as_mut().project().engine, turn, driver);
        self
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if STOP {
            return dispatch::raw::Manifold::progress::<true>(this.engine, view, state);
        }
        if this.engine.control().is_retiring() {
            return ControlFlow::Break(());
        }
        let cycle = Cycle::wait(self, &view.regions().1, state.as_deref_mut());
        let engine = dispatch::raw::Manifold::progress::<false>(
            this.engine,
            view,
            if cycle.is_continue() { state } else { None },
        );
        cycle?;
        engine
    }
}

// SAFETY: shutdown and stopped progress delegate to the exact engine; discovery
// owns no retained native submissions and cannot hide the engine's pending I/O.
unsafe impl<
    'w,
    'd: 'w,
    ID: Identity,
    const MAX: usize,
    N,
    R,
    I,
    E,
    const ENDPOINTS: usize,
    D,
    O,
> dispatch::raw::Resume<'d> for Connector<'w, 'd, ID, MAX, N, D, R, I, O, E, ENDPOINTS>
where
    N: session::Target<'d, ID, MAX> + policy::Compatible<'w, 'd, E::Wire, ID>,
    E: env::Spec,
    E::Wire: 'd,
    E::Transport: Transport,
    I: Eq,
    R: sync::Policy,
    D: discover::Driver<'d>,
    Self: dispatch::raw::Manifold<'d>,
    super::Engine<'w, 'd, ID, N, R, I, E, ENDPOINTS, D::Feedback, side::Disabled>:
        dispatch::raw::Resume<'d>,
{
}
