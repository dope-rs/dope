//! Raw application boundary. [`App`] owns complete lifecycle traversal;
//! runtime-owned session roots choose when it may run.
use dope_sys::io::reactor::event::Report;
use std::{
    num::NonZero,
    ops::{self, ControlFlow},
    pin,
};

use crate::{
    driver::{
        life::{self, finish},
        route::{self, kind::Any},
        schedule,
        settings::{self, claim, errors},
    },
    executor::{
        Observer,
        drive::turn::{modes, scope},
        session::Permit,
    },
    io::event::Dispatch,
    topology::lending,
};
use o3::{
    alloc,
    base::{cell::region, num::bounded},
};

mod progress;
mod sealed;
mod stored;

pub(in crate::executor::raw) use sealed::Sealed;

pub use progress::Progress;
pub(crate) use stored::Stored;

/// Application storage metadata independent of lifecycle eligibility.
pub trait Layout<'d> {
    type Scope: route::Selection;
    /// Pre-park state selected once and retained with this pinned application.
    type ParkPlan: Plan;
}

/// # Safety
/// Visit each unchanged pinned owner once, admitting its fixed Scope route and operation authority.
/// Shutdown retains clients; finish destroys dependents first. Unit plans park; Flat preserves census order.
pub unsafe trait App<'d>: Sized + Layout<'d> {
    type Access;
    const ROUTES: settings::Routes;

    /// Routes on which a nested application may observe a completion.
    const DISPATCH_ROUTES: settings::Routes = if <Self::Scope as route::Selection>::EMPTY {
        settings::Routes::EMPTY
    } else {
        Self::ROUTES
    };

    /// Routes whose installed owners may receive activation.
    const WAKE_ROUTES: settings::Routes = settings::Routes::EMPTY;

    const WATCHDOG: bool = false;

    /// Upper bound on idle coordinator probes, including delegated probes.
    const COORDS: usize = 0;

    const PARK: bool = false;

    /// The unchanged pinned child that receives this owner's default lifecycle traversal.
    fn child<'i>(_: pin::Pin<&mut Self>) -> Option<pin::Pin<&mut (impl App<'d> + 'i)>>
    where
        Self: 'i,
    {
        None::<pin::Pin<&mut ()>>
    }

    fn census(_: pin::Pin<&Self>, counts: &mut Census) -> Result<(), alloc::Overflow> {
        if Self::PARK {
            counts.include_leaf(Self::COORDS)?;
        }
        Ok(())
    }

    /// # Safety
    /// Traverse the same admitted pinned owners in their census order.
    unsafe fn sweep<'app, 'driver, 'turn, 'i>(
        app: pin::Pin<&'app mut Self>,
        sweep: &mut schedule::raw::Sweep<
            'driver,
            'turn,
            'i,
            'd,
            impl Report<Event = crate::Reported>,
        >,
    ) where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        if Self::PARK {
            // SAFETY: this leaf retains the census-admitted root and turn.
            unsafe { sweep.park::<true, Self>(app) };
        }
    }

    /// # Safety
    /// The exact pinned root is installed and admitted. Run this leaf's work
    /// or this aggregate's own coordinator with the same driver and turn.
    unsafe fn park<'app, 'driver, 'turn, 'i>(
        mut app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        if let Some(child) = Self::child(app.as_mut()) {
            // SAFETY: this child shares the installed root's turn and park authority.
            unsafe { App::park(child, turn, driver, permit) };
        }
        if Self::parked(app.as_mut(), turn, driver).is_continue()
            && let Some(child) = Self::child(app)
        {
            unsafe { App::park(child, turn, driver, permit) };
        }
    }

    fn parked(
        _: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    /// Accumulates the routes of the owners actually present in this pinned root.
    fn admit(_: pin::Pin<&Self>, needs: &mut claim::Needs) -> Result<(), errors::Claim> {
        *needs = needs.include(claim::Claim::new(Self::ROUTES))?;
        Ok(())
    }

    /// # Safety
    /// All external clients of this exact pinned owner have ended.
    unsafe fn released(app: pin::Pin<&mut Self>) {
        if let Some(child) = Self::child(app) {
            // SAFETY: the same ended client loans cover this pinned child.
            unsafe { App::<'d>::released(child) };
        }
    }

    fn install(app: pin::Pin<&mut Self>, install: life::Install<'_, 'd>) {
        if let Some(child) = Self::child(app) {
            App::install(child, install);
        }
    }

    /// # Safety
    /// Use this installed root, driver and turn with a target admitted by WAKE_ROUTES.
    /// Break only when a present owner consumed this activation.
    unsafe fn activate<'app, 'driver, 'turn, 'i>(
        mut app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
        Self: 'i,
    {
        if let Some(child) = Self::child(app.as_mut()) {
            return unsafe { App::activate(child, target, turn, driver, permit) };
        }
        let state = region::Cells::from_token(driver.context().state_token());
        Self::observed(app, target, turn, state)
    }

    fn observed(
        _: pin::Pin<&mut Self>,
        _: route::Erased<'d, Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Cells<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    /// Resolves overlapping candidate routes against the receivers actually installed in this root.
    fn has_receiver(_: pin::Pin<&Self>, route: route::Route) -> bool {
        Self::DISPATCH_ROUTES.has_route(route)
    }

    /// A selected receiver consumes the completion or returns it to the driver.
    fn dispatch<'event, 'i>(
        _: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        ops::ControlFlow::Break(event)
    }

    /// Reports waits into the same traversal until an owner can run immediately.
    fn progress<const STOP: bool>(
        _: pin::Pin<&Self>,
        _: Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }

    fn shutdown<'i>(
        app: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        permit: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if let Some(child) = Self::child(app) {
            App::shutdown(child, turn, driver, permit);
        }
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        if let Some(child) = Self::child(app) {
            App::finish(child, install, finish);
        }
    }
}

impl<'d, T: Observer<'d>> Layout<'d> for T {
    type Scope = T::Scope;
    type ParkPlan = ();
}

#[derive(Default)]
pub struct Census {
    parks: usize,
    groups: usize,
    coords: usize,
}

impl Census {
    pub fn coordinate(&mut self) -> Result<(), alloc::Overflow> {
        self.groups = self.groups.checked_add(1).ok_or(alloc::Overflow)?;
        self.coords = self.coords.checked_add(1).ok_or(alloc::Overflow)?;
        Ok(())
    }

    fn include_leaf(&mut self, coords: usize) -> Result<(), alloc::Overflow> {
        self.parks = self.parks.checked_add(1).ok_or(alloc::Overflow)?;
        self.groups = self
            .groups
            .checked_add(usize::from(coords != 0))
            .ok_or(alloc::Overflow)?;
        self.coords = self.coords.checked_add(coords).ok_or(alloc::Overflow)?;
        Ok(())
    }
}

#[derive(Default)]
pub struct Flat {
    parks: usize,
    next: [usize; 2],
    groups: u32,
    coord: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParkError {
    Overflow,
    Excess(NonZero<usize>),
}

#[derive(Clone, Copy, Default)]
pub struct FlatCursor {
    next: [usize; 2],
    coord: u32,
}

pub trait Plan: Sealed + Default {
    type Cursor: Copy + Default;

    fn flat(&mut self) -> Option<&mut Flat>;

    fn cursor(_: &Flat) -> Self::Cursor {
        Self::Cursor::default()
    }

    fn restore<'d, D: App<'d, ParkPlan = Self>>(
        cursor: Self::Cursor,
        app: pin::Pin<&D>,
    ) -> Result<Self, ParkError>;

    fn prepare<'d, D: App<'d, ParkPlan = Self>>(
        &mut self,
        app: pin::Pin<&D>,
    ) -> Result<(), ParkError> {
        let mut count = Census::default();
        D::census(app, &mut count).map_err(|alloc::Overflow| ParkError::Overflow)?;
        Count::new(count.coords).admit()?;
        if let Some(flat) = self.flat() {
            flat.parks = count.parks;
            flat.groups = count.groups as u32;
        }
        Ok(())
    }
}

impl Plan for () {
    type Cursor = ();

    fn flat(&mut self) -> Option<&mut Flat> {
        None
    }

    fn restore<'d, D: App<'d, ParkPlan = Self>>(_: (), _: pin::Pin<&D>) -> Result<Self, ParkError> {
        Ok(())
    }
}

impl Plan for Flat {
    type Cursor = FlatCursor;

    fn flat(&mut self) -> Option<&mut Flat> {
        Some(self)
    }

    fn cursor(joined: &Flat) -> FlatCursor {
        FlatCursor {
            next: joined.next,
            coord: joined.coord,
        }
    }

    fn restore<'d, D: App<'d, ParkPlan = Self>>(
        cursor: FlatCursor,
        app: pin::Pin<&D>,
    ) -> Result<Self, ParkError> {
        let mut plan = Self::default();
        if D::PARK {
            plan.prepare(app)?;
            for (next, prior) in plan.next.iter_mut().zip(cursor.next) {
                if prior < plan.parks {
                    *next = prior;
                }
            }
            if cursor.coord < plan.groups {
                plan.coord = cursor.coord;
            }
        }
        Ok(plan)
    }
}

impl Flat {
    pub(crate) fn run<'d, D, P, S, R>(
        core: &mut scope::Core<'_, 'd, modes::App<'_, '_, 'd, D, P, S>, R>,
    ) where
        D: App<'d>,
        P: lending::Project<D>,
        R: Report<Event = crate::Reported>,
    {
        drop(core.mode.grant.take());
        if !D::PARK {
            return;
        }
        let stored = core.mode.token.pin_mut(core.mode.stored).project();
        let app = lending::Project::<D>::exclusive(stored.app);
        let turn = core.turn.turn();
        let driver = &mut *core.driver;
        let Some(plan) = stored.park.flat() else {
            // SAFETY: the executing turn owns this installed root and its driver.
            unsafe { D::park(app, turn, driver, core.mode.permit) };
            return;
        };
        let ahead = [
            start(&mut plan.next[0], turn.app().remaining(), plan.parks),
            start(&mut plan.next[1], turn.maint().remaining(), plan.parks),
        ];
        let mut next = plan.coord as usize;
        let coord = start(&mut next, turn.coord().remaining(), plan.groups as usize);
        plan.coord = next as u32;
        let mut sweep = schedule::raw::Sweep {
            turn,
            driver,
            permit: core.mode.permit,
            parks: plan.parks,
            ahead,
            groups: plan.groups,
            coord: coord as u32,
        };
        // SAFETY: preparation admitted the same pinned traversal and its counts.
        unsafe { D::sweep(app, &mut sweep) };
    }
}

fn start(next: &mut usize, credits: usize, count: usize) -> usize {
    if credits == 0 || count <= 1 {
        return 0;
    }
    let at = *next;
    let next_at = at.wrapping_add(1);
    *next = if next_at == count { 0 } else { next_at };
    at
}

/// One complete coordinator count classified at installation.
#[derive(Clone, Copy, Debug)]
pub enum Count {
    Bounded(bounded::raw::U32<0, { schedule::LIMIT as u32 }>),
    Excess(NonZero<usize>),
}

impl Count {
    pub const fn new(value: usize) -> Self {
        match bounded::raw::U32::from_usize(value) {
            Some(value) => Self::Bounded(value),
            None => Self::Excess(NonZero::<usize>::MIN.saturating_add(value - 1)),
        }
    }

    pub const fn get(self) -> usize {
        match self {
            Self::Bounded(value) => value.into_usize(),
            Self::Excess(value) => value.get(),
        }
    }

    fn admit(self) -> Result<(), ParkError> {
        match self {
            Self::Bounded(_) => Ok(()),
            Self::Excess(count) => Err(ParkError::Excess(count)),
        }
    }
}
