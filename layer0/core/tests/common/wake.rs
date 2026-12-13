use dope_core::dope_sys::io::reactor::event::Report;
use dope_test::setup::support::Targets as _;
use o3::base::{cell::region, num::Epoch};
use std::{cell::Cell, convert, num, ops::ControlFlow, pin::Pin, task::Poll};

use dope_core::{
    control,
    driver::{
        self,
        life::Lifecycle,
        route::{self, KeyTag, indices::SlotIndex, kind::Any},
        schedule::{self, clock::timer, ready, ready::wake::Address},
    },
    executor::{self, root, session::Permit},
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
    Storm(usize),
    Defer,
    Unlink,
}

type Sequence<'d, T> = region::Value<region::Identity<'d, 1>, Vec<T>>;

pub struct Ready<'a, 'd> {
    pub slots: &'a Sequence<'d, Option<ready::Slot<'d, KeyTag<0>>>>,
    pub action: Action,
    pub seen: &'a Sequence<'d, SlotIndex>,
    pub count: &'a Cell<usize>,
}

impl<'d> Ready<'_, 'd> {
    pub fn try_slot(
        driver: driver::Reference<'d>,
        index: u16,
    ) -> Result<(ready::Slot<'d, KeyTag<0>>, Address<'d>), ready::Capacity> {
        let target = driver.tuned_target(SlotIndex::from(index));
        let slot = driver.ready().make_slot(target.dispatch())?;
        let address = slot.target().into();
        Ok((slot, address))
    }
}

impl<'d> executor::Observer<'d> for Ready<'_, 'd> {
    type Scope = convert::Infallible;
    const WAKE: Option<route::Id> = Some(route::Id::fixed::<0>());

    fn activated(
        this: Pin<&Self>,
        target: route::Erased<'d, Any>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        assert_eq!(target.epoch(), Epoch::INITIAL);
        let index = target.slot();
        let state = driver.context().state_token();
        let seen = state.borrow_mut(this.seen);
        seen.push(index);
        let count = seen.len();
        this.count.set(count);
        let slots = state.borrow_mut(this.slots);
        let slot = match this.action {
            Action::Storm(until) if count <= until => index.index().into_usize(),
            _ if count != 1 => return ControlFlow::Break(()),
            Action::None | Action::Storm(_) => return ControlFlow::Break(()),
            Action::Unlink => {
                assert!(slots[1].take().is_some());
                return ControlFlow::Break(());
            }
            Action::Coalesce => 1,
            Action::Repeat => 0,
            Action::Defer => slots.len() - 1,
        };
        let Some(slot) = &slots[slot] else {
            unreachable!("removed")
        };
        slot.activate();
        ControlFlow::Break(())
    }
}

pub struct Manual<const PARK: bool> {
    pub id: usize,
    pub credits: Cell<(usize, usize)>,
}

impl<'d, const PARK: bool> executor::Observer<'d> for Manual<PARK> {
    type Scope = convert::Infallible;
    const WAKE: Option<route::Id> = Some(route::Id::fixed::<0>());
    const PARK: bool = PARK;

    fn activated(
        _: Pin<&Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        if target.slot() == SlotIndex::ZERO {
            for _ in 0..schedule::LIMIT {
                assert!(turn.coord().take().is_ok());
            }
        } else {
            for _ in 0..turn.app().remaining() {
                assert!(turn.app().permit().is_some());
            }
        }
        ControlFlow::Break(())
    }

    fn parked<'i>(
        owner: Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        owner
            .credits
            .set((turn.app().remaining(), turn.coord().remaining()));
    }
}

impl<'d, const PARK: bool> control::Project<'d> for Manual<PARK> {
    type View<'step>
        = &'step usize
    where
        'd: 'step;

    fn project<'step>(owner: control::Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        &owner.inspect().get_ref().id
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

pub struct Storm<'a, 'd> {
    pub count: &'a Cell<usize>,
    pub alarm: timer::Alarm<'d>,
    pub next: usize,
    pub until: usize,
}

impl<'d> root::Root<'d> for Storm<'_, 'd> {
    type Output = usize;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<usize> {
        let (this, wake, work, _) = context.into_parts();
        let this = this.get_mut();
        let count = this.count.get();
        assert_eq!(count, this.next, "one ready budget per timer wake");
        if count == this.until {
            return Poll::Ready(count);
        }
        this.next += schedule::LIMIT;
        this.alarm.arm(work.clock().now().into(), wake.into());
        Poll::Pending
    }
}
