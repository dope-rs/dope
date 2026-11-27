use std::{cell::Cell, marker::PhantomData, pin, task::Poll};

use dope::core::{
    driver::{
        self,
        route::KeyTag,
        schedule::{
            self,
            app::step::Flow,
            ready::task::{
                owner,
                owner::{Generation, Lane},
            },
        },
        settings,
    },
    executor::{
        raw::{App, Layout},
        root,
    },
};
use dope_fiber::task::storage::{
    fixed::schedule::{Storage, result::Selection},
    scope::Scope,
};

use crate::common::schedule::tasks::fixtures::WakeProbe;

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
    pub plane: Scope<'s, pin::Pin<&'s mut Storage<'d, WakeProbe<'d>, (), usize, Tasks>>>,
    pub routes: [driver::route::Operation<'d, KeyTag<0>>; 2],
    pub owners: [owner::Owner<Tasks>; 2],
    pub first: bool,
}

impl<'s, 'd: 's> Layout<'d> for &mut Parents<'s, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: this installed borrow retains the same pinned plane and its two root routes.
unsafe impl<'s, 'd: 's> App<'d> for &mut Parents<'s, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        event: driver::route::Erased<'d, driver::route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl dope::core::io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let this = app.get_mut();
        let index = this
            .routes
            .iter()
            .position(|route| route.matches(event))
            .expect("parent event");
        if this.first {
            assert_eq!(index, 0, "foreign parent dispatch must be consumed first");
            this.first = false;
        }
        let owner = owner::Scope::Exact(this.owners[index]);
        {
            let work = turn.app();
            let _share = work.share::<{ schedule::LIMIT }>();
            if let Selection::Ready(item) = this.plane.as_mut().select(owner, work) {
                super::poll(item, driver.context()).1.settle(Flow::Yield);
            }
        }
        this.plane.as_mut().wake(owner);
        true
    }
}

pub struct AfterTransfer<'a> {
    pub first: bool,
    pub polls: &'a Cell<usize>,
}

impl<'d> root::Root<'d> for AfterTransfer<'_> {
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
