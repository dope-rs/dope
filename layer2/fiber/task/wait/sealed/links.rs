use std::{mem, ops::ControlFlow, pin::Pin};

use o3::depot::queue::links::wait::{self, Change, Endpoint as _};

use crate::{
    driver::{
        self,
        route::table::conn,
        schedule::{app, ready::wake},
    },
    task::{
        context,
        wait::{Capacity, Error, Length, Registration, WakeStatus},
    },
};

type Node<'target, 'd> = wait::Waiter<'target, wake::Address<'d>>;

fn registered<'d>(
    node: Pin<&Node<'_, 'd>>,
    next: wake::Address<'d>,
    change: Change<wake::Address<'d>>,
) {
    match change {
        Change::Present(old) if old != next => {
            let _ = node.rearm(next);
            old.wake();
        }
        Change::Moved(old) => old.wake(),
        Change::Fresh | Change::Present(_) => {}
    }
}

fn deliver<'d>(next: app::Next<'_, 'd, wake::Address<'d>, ()>) -> ControlFlow<WakeStatus> {
    match next {
        app::Next::Item(wake, _permit) => {
            wake.wake();
            ControlFlow::Continue(())
        }
        app::Next::Empty => ControlFlow::Break(WakeStatus::Complete),
        app::Next::Exhausted(()) => ControlFlow::Break(WakeStatus::Pending),
    }
}

/// An inline bounded FIFO of caller-owned waiters with O(1) operations.
pub struct Queue<'d>(wait::Fifo<wake::Address<'d>>);

impl<'d> Queue<'d> {
    pub const fn new(_: driver::Reference<'d>, capacity: Capacity) -> Self {
        Self(wait::Fifo::new(capacity.get()))
    }

    pub const fn for_conns(driver: driver::Reference<'d>, capacity: conn::Capacity) -> Self {
        Self::new(driver, Capacity::new(capacity.count().get() as usize))
    }

    pub fn try_register<'target>(
        &'target self,
        waiter: Pin<&Waiter<'target, 'd>>,
        context: &context::Context<'_, 'd>,
    ) -> Result<(), Error<'d>> {
        let next = context.completion();
        let node = waiter.project_ref().0;
        let change = self
            .0
            .try_register(node, next)
            .map_err(|wake| Error::QueueFull {
                capacity: Capacity::new(self.0.len()),
                wake,
            })?;
        registered(node, next, change);
        Ok(())
    }

    pub fn wake(&self, work: app::Work<'_, 'd>) -> WakeStatus {
        loop {
            if let ControlFlow::Break(status) = deliver(work.try_pop(&self.0)) {
                return status;
            }
        }
    }

    pub fn wake_all(&self) {
        while let Some(wake) = self.0.pop() {
            wake.wake();
        }
    }

    pub fn wake_one(&self, work: app::Work<'_, 'd>) -> WakeStatus {
        deliver(work.try_pop(&self.0))
            .break_value()
            .unwrap_or(WakeStatus::Complete)
    }

    pub fn len(&self) -> Length {
        Length::new(self.0.len())
    }

    pub(in crate::task::wait) fn contains(&self, waiter: &Waiter<'_, 'd>) -> bool {
        self.0.contains(&waiter.0)
    }
}

/// A one-word endpoint containing at most one caller-owned waiter.
#[derive(Default)]
pub struct Slot<'d>(wait::Slot<wake::Address<'d>>);

impl<'d> Slot<'d> {
    pub const fn new() -> Self {
        Self(wait::Slot::new())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn try_register<'target>(
        &'target self,
        waiter: Pin<&Waiter<'target, 'd>>,
        context: &context::Context<'_, 'd>,
    ) -> Result<(), Error<'d>> {
        let next = context.completion();
        let node = waiter.project_ref().0;
        let change = self.0.try_register(node, next).map_err(Error::SlotFull)?;
        registered(node, next, change);
        Ok(())
    }

    pub fn wake_one(&self, work: app::Work<'_, 'd>) -> WakeStatus {
        deliver(work.try_pop(&self.0))
            .break_value()
            .unwrap_or(WakeStatus::Complete)
    }

    pub fn wake(&self) {
        if let Some(wake) = self.0.pop() {
            wake.wake();
        }
    }
}

/// A caller-owned pinned registration; the invariant target borrow outlives unlinking.
#[pin_project::pin_project]
#[derive(Default)]
pub struct Waiter<'target, 'd>(#[pin] Node<'target, 'd>);

impl<'d> Waiter<'_, 'd> {
    pub const fn new() -> Self {
        Self(wait::Waiter::new())
    }

    /// Refreshes the wake target of an existing registration in its current FIFO position.
    pub fn rearm(self: Pin<&Self>, context: &context::Context<'_, 'd>) {
        let next = context.completion();
        if let Some(old) = self.project_ref().0.rearm(next)
            && old != next
        {
            old.wake();
        }
    }

    pub fn unregister(self: Pin<&Self>) {
        self.project_ref().0.unregister();
    }

    pub fn registration(&self) -> Registration {
        if self.0.current().is_some() {
            Registration::Active
        } else {
            Registration::Vacant
        }
    }
}

const _: () = {
    assert!(mem::align_of::<Queue<'static>>() >= 2);
    assert!(mem::align_of::<Slot<'static>>() >= 2);
    assert!(mem::size_of::<Queue<'static>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Slot<'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Waiter<'static, 'static>>() == 5 * mem::size_of::<usize>());
};
