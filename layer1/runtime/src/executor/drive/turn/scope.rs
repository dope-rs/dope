use std::{mem, ops::ControlFlow};

use dope_core::{
    driver,
    driver::{
        life,
        schedule::{self, clock, ready, state},
    },
    io::Event,
};
use drive::turn;
use o3::base::cell::brand;
use state::scope;
use turn::{
    modes,
    ready::{Ready, RootReady},
    routes,
};

use crate::executor::{self, drive};

pub(crate) struct Scope<'run, 'app, 'd: 'app, D: executor::raw::Layout<'d>, S> {
    driver: driver::Context<'run, 'd>,
    view: executor::raw::View<'app, 'd, D, S, D::ParkPlan>,
    token: &'run mut brand::Token<brand::Identity<'d>>,
    schedule: scope::Scope<'run, 'd>,
    pending: &'run mut Option<Event<'d>>,
}

const _: () = {
    assert!(mem::size_of::<Boot<'_, '_>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Boot<'_, '_>>() == mem::align_of::<usize>());
};

/// Exclusive startup authority admitted without unresolved application completions.
pub(crate) struct Boot<'run, 'd> {
    driver: driver::Context<'run, 'd>,
    schedule: scope::Scope<'run, 'd>,
}

pub(crate) struct Core<'turn, 'd, M> {
    pub(super) driver: driver::Context<'turn, 'd>,
    pub(super) turn: scope::Guard<'turn, 'd>,
    pub(super) mode: M,
}

impl<'run, 'app, 'd: 'app, D, S> Scope<'run, 'app, 'd, D, S>
where
    D: executor::raw::App<'d>,
{
    pub(crate) fn new(
        scope: &'run mut life::Scope<'_, 'd>,
        view: executor::raw::View<'app, 'd, D, S, D::ParkPlan>,
        pending: &'run mut Option<Event<'d>>,
    ) -> Self {
        let (token, driver, schedule) = scope.split();
        Self {
            driver,
            view,
            token,
            schedule,
            pending,
        }
    }

    pub(crate) fn next_app(
        &mut self,
        tick: clock::Sample,
        shutdown: impl FnMut() -> turn::Status,
    ) -> Result<Ready<'_, 'd, modes::App<'_, 'app, 'd, D, S>>, drive::Error> {
        let (core, pending) = self.begin(tick);
        Ready::new(core, pending, shutdown)
    }

    fn begin(
        &mut self,
        tick: clock::Sample,
    ) -> (
        Core<'_, 'd, modes::App<'_, 'app, 'd, D, S>>,
        &mut Option<Event<'d>>,
    ) {
        let turn = self.schedule.begin_at(tick);
        let park = if D::PARK {
            turn.turn().app().lease()
        } else {
            None
        };
        let core = Core {
            driver: self.driver.reborrow(),
            turn,
            mode: modes::App {
                view: self.view,
                token: &mut *self.token,
                park,
            },
        };
        (core, self.pending)
    }

    pub(crate) fn driver_ref(&self) -> driver::Reference<'d> {
        self.driver.driver_ref()
    }

    pub(crate) fn next_root<'turn>(
        &'turn mut self,
        root: &ready::Slot<'d, routes::Wake>,
        tick: clock::Sample,
        shutdown: impl FnMut() -> turn::Status,
    ) -> Result<RootReady<'turn, 'd, modes::App<'turn, 'app, 'd, D, S>>, drive::Error> {
        let (core, pending) = self.begin(tick);
        RootReady::new_app(core, pending, root, shutdown)
    }
}

impl<'run, 'd> Boot<'run, 'd> {
    pub(crate) fn try_new<Q>(
        core: &'run mut executor::session::Core<'_, 'd, Q>,
    ) -> Result<Self, life::Busy> {
        if core.pending.is_some() {
            return Err(life::Busy);
        }
        core.scope.try_boot()?;
        let (_, driver, schedule) = core.scope.split();
        Ok(Self { driver, schedule })
    }

    pub(crate) fn driver_ref(&self) -> driver::Reference<'d> {
        self.driver.driver_ref()
    }

    pub(crate) fn next_root<'turn>(
        &'turn mut self,
        root: &ready::Slot<'d, routes::Wake>,
        tick: clock::Sample,
        shutdown: impl FnMut() -> turn::Status,
    ) -> Result<RootReady<'turn, 'd, modes::Boot>, drive::Error> {
        let core = Core {
            driver: self.driver.reborrow(),
            turn: self.schedule.begin_at(tick),
            mode: modes::Boot,
        };
        RootReady::new_boot(core, root, shutdown)
    }
}

impl<'app, 'd: 'app, D, S> Core<'_, 'd, modes::App<'_, 'app, 'd, D, S>>
where
    D: executor::raw::App<'d>,
{
    pub(in crate::executor) fn progress<const STOP: bool>(
        &self,
        mut waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let driver = self.driver.driver_ref();
        let view = executor::raw::Progress::new(self.driver.regions(), driver.clock());
        let app = self.mode.view.app(self.mode.token);
        D::progress::<STOP>(app, view, waits.as_deref_mut())?;
        if STOP && driver.has_deferred() {
            return ControlFlow::Break(());
        }
        if let Some(waits) = waits
            && (!STOP || waits.as_ref().is_some())
            && let Some(due) = driver.timer().earliest()
        {
            waits.until(due);
        }
        ControlFlow::Continue(())
    }
}

impl<'d, M> Core<'_, 'd, M>
where
    M: modes::Mode<'d>,
{
    pub(super) fn is_quiet(&self) -> bool {
        !self.turn.is_exhausted() && !self.driver.driver_ref().ready().has_ready()
    }
}
