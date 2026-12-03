use dope::core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin, task::Poll};

use dope::core::executor::task::storage::{
    Scope,
    fixed::schedule::{Pool, result::Selection},
};
use dope::core::{
    driver::{
        life,
        route::{self, KeyTag, kind::Any},
        schedule::{
            self,
            ready::task::owner::{self, Generation, Lane},
        },
        settings,
    },
    executor::{self, root},
};

use crate::common::{Reported, schedule::tasks::fixtures::WakeProbe};

#[derive(Clone, Copy)]
pub struct Stamp(pub(crate) owner::Lane, pub(crate) owner::Generation);

impl Stamp {
    pub fn try_new(lane: u32, stamp: u32) -> Result<Self, owner::Invalid> {
        Ok(Self(Lane::try_from(lane)?, Generation::from_u32(stamp)))
    }
}

#[derive(Clone, Copy)]
pub enum Tasks {}

impl owner::Identity for Stamp {
    fn parts(self) -> (owner::Lane, owner::Generation) {
        (self.0, self.1)
    }
}

impl owner::Source for Tasks {
    type Identity = Stamp;
}

pub struct Parents<'s, 'd: 's> {
    pub plane: Scope<'s, pin::Pin<&'s mut Pool<'d, WakeProbe<'d>, (), usize, Tasks>>>,
    pub routes: [route::Operation<'d, KeyTag<0>>; 2],
    pub owners: [owner::Owner<Tasks>; 2],
    pub first: Result<bool, Option<usize>>,
}

impl<'s, 'd: 's> executor::raw::Layout<'d> for &mut Parents<'s, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: this installed borrow retains the same pinned plane and its two root routes.
unsafe impl<'s, 'd: 's> executor::raw::App<'d> for &mut Parents<'s, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        event: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let this = app.get_mut();
        let Some(index) = this.routes.iter().position(|route| route.matches(event)) else {
            if this.first.is_ok() {
                this.first = Err(None);
            }
            return ControlFlow::Continue(());
        };
        if this.first == Ok(true) {
            this.first = if index == 0 {
                Ok(false)
            } else {
                Err(Some(index))
            };
        }
        let owner = owner::Scope::Exact(this.owners[index]);
        {
            let work = turn.app();
            let _share = work.share::<{ schedule::LIMIT }>();
            if let Selection::Ready(item) = this.plane.as_mut().select(owner, work) {
                let _ = super::poll(item, driver.context());
            }
        }
        this.plane.as_mut().wake(owner);
        ControlFlow::Break(())
    }
}

pub struct Resumed<'a> {
    pub first: bool,
    pub polls: &'a Cell<usize>,
}

impl<'d> root::Root<'d> for Resumed<'_> {
    type Output = usize;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<usize> {
        let (root, wake, _, _) = context.into_parts();
        let this = root.get_mut();
        if this.first {
            this.first = false;
            wake.wake();
            Poll::Pending
        } else {
            Poll::Ready(this.polls.get())
        }
    }
}
