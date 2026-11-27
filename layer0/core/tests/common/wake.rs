use std::{cell::Cell, marker, num, pin::Pin, task::Poll};

use dope_core::driver::{
    self,
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::ready::{self, wake::table},
    settings,
};
use o3::{base::num::bounded, depot::queue::resident};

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

impl<'d> dope_core::executor::raw::Layout<'d> for Ready<'_, 'd> {
    type Scope = marker::PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the slots retain this driver's admitted route until the installed
// owner is retired. Activation only updates those slots and local observations.
unsafe impl<'d> dope_core::executor::raw::App<'d> for Ready<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        this: Pin<&'app mut Self>,
        target: driver::route::Erased<'d, driver::route::kind::Any>,
        _: driver::schedule::Turn<'turn, 'd>,
        _: &'driver mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let this = this.get_mut();
        assert_eq!(target.epoch(), Epoch::INITIAL);
        this.seen.push(target.slot());
        this.count.set(this.seen.len());
        if this.seen.len() == 1 {
            match this.action {
                Action::None => {}
                Action::Coalesce => this.slots[1].as_ref().expect("second slot").activate(),
                Action::Repeat => this.slots[0].as_ref().expect("first slot").activate(),
                Action::Defer => this
                    .slots
                    .last()
                    .and_then(Option::as_ref)
                    .expect("last slot")
                    .activate(),
                Action::Unlink => assert!(this.slots[1].take().is_some()),
            }
        }
        true
    }
}

pub struct Seen<'a> {
    pub count: &'a Cell<usize>,
    pub expected: usize,
    pub first: Option<usize>,
}

impl<'d> dope_core::executor::root::Root<'d> for Seen<'_> {
    type Output = usize;

    fn poll(context: dope_core::executor::root::Context<'_, 'd, Self>) -> Poll<usize> {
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

pub struct Completion<'d>(table::Table<'d>);

impl<'d> Completion<'d> {
    pub fn try_new(driver: driver::Reference<'d>) -> Result<Self, resident::Error> {
        Ok(Self(table::Table::try_new(driver, 2)?))
    }

    pub fn table(&self) -> &table::Table<'d> {
        &self.0
    }

    pub fn with<'target, R>(
        &'target self,
        run: impl for<'scope> FnOnce(Slot<'scope>, table::Sink<'scope, 'target, 'd>) -> R,
    ) -> R {
        let mut state = ();
        table::Table::with_source(
            Source {
                state: &mut state,
                table: self,
            },
            |_, scope, sink| {
                run(
                    Slot {
                        _scope: scope,
                        index: bounded::U32::exact::<1>(),
                    },
                    sink,
                )
            },
        )
    }
}

#[derive(Clone, Copy)]
pub struct Slot<'scope> {
    _scope: table::Scope<'scope>,
    index: bounded::U32<0, { u32::MAX - 1 }>,
}

struct Source<'a, 'target, 'd> {
    state: &'a mut (),
    table: &'target Completion<'d>,
}

// SAFETY: Completion owns exactly two slots for its full borrow. Its scoped
// callback admits only slot one and cannot replace the retained table.
unsafe impl<'a, 'target: 'a, 'd: 'target> table::raw::Source<'a, 'target, 'd>
    for Source<'a, 'target, 'd>
{
    type State = ();

    fn parts(self) -> (&'a mut Self::State, &'target table::Table<'d>) {
        (self.state, self.table.table())
    }
}

// SAFETY: only Completion::with constructs this index, branded by the source
// of its two-slot table. Index one stays in bounds for the retained table borrow.
unsafe impl<'scope> table::raw::Index<'scope> for Slot<'scope> {
    fn index(self) -> bounded::U32<0, { u32::MAX - 1 }> {
        self.index
    }
}
