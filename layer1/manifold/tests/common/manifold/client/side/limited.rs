use std::{ops::ControlFlow, pin::Pin};

use dope_core::driver::schedule;
use dope_manifold::app::dispatch::raw;
use dope_runtime::executor;

#[pin_project::pin_project]
pub struct Limited<M> {
    #[pin]
    pub(crate) inner: M,
}

impl<'d, M> raw::Projection<'d> for Limited<M> {
    type Inner = M;

    fn inner(self: Pin<&Self>) -> Pin<&M> {
        self.project_ref().inner
    }

    fn inner_mut(self: Pin<&mut Self>) -> Pin<&mut M> {
        self.project().inner
    }
}

// SAFETY: every lifecycle operation retains the same installed, pinned owner.
// The shared quota changes only its available maintenance work for this call.
unsafe impl<'d, M: raw::Manifold<'d>> raw::Manifold<'d> for Limited<M> {
    type Route = M::Route;
    type Dispatch = raw::Projected<Self>;
    type Install = raw::Projected<Self>;
    type Finish = raw::Projected<Self>;
    type Activate = raw::Projected<Self>;
    type PrePark = M::PrePark;
    type Shutdown = M::Shutdown;

    const COORDS: usize = M::COORDS;

    unsafe fn pre_park<'a, 'turn>(
        mut self: Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut raw::Context<'_, 'd, Self::PrePark>,
    ) -> Pin<&'a mut Self> {
        {
            let _share = turn.reborrow().maint().share::<{ schedule::LIMIT }>();
            // SAFETY: projection retains the exact installed owner and all loans.
            unsafe { M::pre_park(self.as_mut().project().inner, turn, driver) };
        }
        self
    }

    fn shutdown<'a, 'turn>(
        mut self: Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &mut raw::Context<'_, 'd, Self::Shutdown>,
    ) -> Pin<&'a mut Self> {
        {
            let _share = turn.reborrow().maint().share::<{ schedule::LIMIT }>();
            M::shutdown(self.as_mut().project().inner, turn, driver);
        }
        self
    }

    fn progress<const STOP: bool>(
        self: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        raw::Manifold::progress::<STOP>(raw::Projection::inner(self), view, state)
    }
}

// SAFETY: the wrapper forwards complete shutdown, quiescence and finalization.
unsafe impl<'d, M: raw::Resume<'d>> raw::Resume<'d> for Limited<M> {}
