use std::{cell::Cell, marker, num, ops::ControlFlow, pin::Pin, task::Poll};
use {dope_core::dope_sys::io::reactor::event::Report, o3::base::num::Epoch};

use dope_core::{
    driver::{
        life::Lifecycle,
        route::{self, KeyTag, indices::SlotIndex, kind::Any},
        schedule::{self, ready},
        settings,
    },
    executor::{self, root},
};

pub const ONE_LANE: num::NonZero<usize> = num::NonZero::<usize>::MIN;
pub const TWO_LANES: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(1);
pub const THREE_LANES: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(2);
pub const FOUR_LANES: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(3);
pub const MANY_LANES: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(4_095);

#[derive(Clone, Copy)]
pub enum Action {
    None,
    Coalesce,
    Repeat,
    Defer,
    Unlink,
}

pub struct Ready<'a, 'd> {
    pub slots: Vec<Option<ready::Slot<'d, KeyTag<0>>>>,
    pub action: Action,
    pub seen: &'a mut Vec<SlotIndex>,
    pub count: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Ready<'_, 'd> {
    type Scope = marker::PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the slots retain this driver's admitted route until the installed
// owner is retired. Activation only updates those slots and local observations.
unsafe impl<'d> executor::raw::App<'d> for Ready<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        this: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let this = this.get_mut();
        assert_eq!(target.epoch(), Epoch::INITIAL);
        this.seen.push(target.slot());
        this.count.set(this.seen.len());
        if this.seen.len() == 1 {
            let slot = match this.action {
                Action::None => return ControlFlow::Break(()),
                Action::Unlink => {
                    assert!(this.slots[1].take().is_some());
                    return ControlFlow::Break(());
                }
                Action::Coalesce => this.slots.get(1),
                Action::Repeat => this.slots.first(),
                Action::Defer => this.slots.last(),
            }
            .and_then(Option::as_ref);
            assert!(slot.is_some(), "selected ready slot");
            if let Some(slot) = slot {
                slot.activate();
            }
        }
        ControlFlow::Break(())
    }
}

pub struct Seen<'a> {
    count: &'a Cell<usize>,
    expected: usize,
    first: Option<usize>,
}

impl<'a> Seen<'a> {
    pub fn new(count: &'a Cell<usize>, expected: usize) -> Self {
        Self {
            count,
            expected,
            first: None,
        }
    }
}

impl<'d> root::Root<'d> for Seen<'_> {
    type Output = usize;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<usize> {
        let (this, wake, _, _) = context.into_parts();
        let this = this.get_mut();
        let count = this.count.get();
        let first = *this.first.get_or_insert(count);
        if count >= this.expected {
            Poll::Ready(first)
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}
