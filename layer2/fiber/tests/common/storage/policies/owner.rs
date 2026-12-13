use dope::core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin, task::Poll};

use dope::core::{
    driver::{
        life,
        route::{self, KeyTag, kind::Any},
        schedule::{
            self,
            ready::node::owner::{self, Generation, Lane},
        },
    },
    executor::{self, root},
};
use dope_fiber::task::{
    storage::Scope, storage::fixed::schedule::Pool, storage::fixed::schedule::entry,
    storage::fixed::schedule::queue::PrepareError, storage::fixed::schedule::result::Selection,
};
use o3::{base::num::bounded, depot::capacity::Count};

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

impl Tasks {
    pub fn try_pool<'d, F, D, T: Copy, const N: u32>(
        tasks: u32,
    ) -> Result<Pool<'d, F, D, T, Self>, PrepareError> {
        let lanes = bounded::raw::NonZeroU32::<1, N>::exact::<N>().nonzero();
        Pool::try_owned(Count::new(tasks), owner::Capacity::new(lanes))
    }

    pub fn ready<'p, 't, 'd, F, T: Copy>(
        pick: Selection<'p, 't, 'd, F, T, Self>,
    ) -> Option<entry::Item<'p, 't, 'd, F, T, Self>> {
        match pick {
            Selection::Ready(item) => Some(item),
            Selection::Idle | Selection::Yielded => None,
        }
    }
}

type Plane<'s, 'd> = Scope<'s, pin::Pin<&'s mut Pool<'d, WakeProbe<'d>, (), usize, Tasks>>>;

pub struct Parents<'p, 's, 'd> {
    pub plane: Cell<Option<&'p mut Plane<'s, 'd>>>,
    pub routes: [route::Operation<'d, KeyTag<0>>; 2],
    pub owners: [owner::Owner<Tasks>; 2],
    pub first: Cell<Result<bool, Option<usize>>>,
}

impl<'d> executor::Observer<'d> for &Parents<'_, '_, 'd> {
    type Scope = PhantomData<KeyTag<0>>;
    const WAKE: Option<route::Id> = Some(route::Id::fixed::<0>());

    fn activated(
        this: pin::Pin<&Self>,
        event: route::Erased<'d, Any>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<()> {
        let index = event.slot().index().into_usize();
        if index >= this.routes.len() || !this.routes[index].matches(event) {
            if this.first.get().is_ok() {
                this.first.set(Err(None));
            }
            return ControlFlow::Continue(());
        }
        let Some(plane) = this.plane.take() else {
            this.first.set(Err(Some(index)));
            return ControlFlow::Continue(());
        };
        if this.first.get() == Ok(true) {
            this.first.set(if index == 0 {
                Ok(false)
            } else {
                Err(Some(index))
            });
        }
        let owner = owner::Scope::Exact(this.owners[index]);
        {
            let work = turn.app();
            let _share = work.share::<{ schedule::LIMIT }>();
            if let Selection::Ready(item) = plane.as_mut().select(owner, work) {
                let _ = item.poll(driver.context());
            }
        }
        plane.try_wake(owner);
        this.plane.set(Some(plane));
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
