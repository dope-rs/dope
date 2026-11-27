use core::{mem, mem::ManuallyDrop, pin, task::Poll};

use crate::{abi, context, task::storage::slots::{self, State, Task}};

pub(super) union Value<F, O> {
    vacant: (),
    fiber: ManuallyDrop<F>,
    output: ManuallyDrop<O>,
}

impl<F, O> Value<F, O> {
    /// # Safety
    /// The fiber field must be the union's initialized value.
    unsafe fn drop_fiber(&mut self) {
        // SAFETY: the caller selects the initialized fiber; it is not moved.
        unsafe { ManuallyDrop::drop(&mut self.fiber) };
    }
}

/// Exclusive proof that one task slot retains its live pinned fiber.
#[repr(transparent)]
pub(crate) struct Live<'a, F, O> {
    slot: pin::Pin<&'a mut Task<F, O>>,
}

impl<'a, F, O> Live<'a, F, O> {
    /// # Safety
    /// This exact exclusive slot must retain its live pinned fiber.
    pub(crate) unsafe fn exact(slot: pin::Pin<&'a mut Task<F, O>>) -> Self {
        Self { slot }
    }

    pub(crate) fn fiber(&mut self) -> pin::Pin<&mut F> {
        Live { slot: self.slot.as_mut() }.into_fiber()
    }

    pub(crate) fn into_fiber(self) -> pin::Pin<&'a mut F> {
        // SAFETY: the phase proof selects the original pinned fiber.
        unsafe { self.slot.map_unchecked_mut(|slot| &mut *slot.value.fiber) }
    }

    pub(crate) fn complete(mut self, output: O) -> Done<'a, F, O> {
        // SAFETY: this exclusive phase owns the initialized pinned fiber.
        let slot = unsafe { self.slot.as_mut().get_unchecked_mut() };
        unsafe { slot.value.drop_fiber() };
        slot.value.output = ManuallyDrop::new(output);
        slot.state = State::Staged;
        Done { slot: self.slot }
    }

    pub(crate) fn discard(self) {
        // SAFETY: this phase owns the initialized pinned fiber until its drop.
        unsafe { self.slot.get_unchecked_mut().vacate() };
    }
}

/// Exclusive proof that one task slot is in its terminal output phase.
#[repr(transparent)]
pub(crate) struct Done<'a, F, O> {
    slot: pin::Pin<&'a mut Task<F, O>>,
}

impl<'a, F, O> Done<'a, F, O> {
    /// # Safety
    /// This exact slot must contain its initialized terminal output.
    pub(in crate::task) unsafe fn exact(slot: pin::Pin<&'a mut Task<F, O>>) -> Self {
        Self { slot }
    }

    pub(crate) fn into_mut(self) -> &'a mut O {
        // SAFETY: this phase retains the initialized, unpinned output.
        unsafe { &mut *self.slot.get_unchecked_mut().value.output }
    }

    pub(crate) fn take(self) -> O {
        // SAFETY: Done retains the exclusive pinned slot; its output is unpinned.
        let slot = unsafe { self.slot.get_unchecked_mut() };
        // SAFETY: construction proved output is the initialized union field.
        let output = unsafe { ManuallyDrop::take(&mut slot.value.output) };
        // SAFETY: output was moved above and Vacant has no live union field.
        slot.value.vacant = ();
        slot.state = State::Vacant;
        output
    }
}

impl<F, O> Task<F, O> {
    pub(crate) fn poll<'a, 'd>(
        self: pin::Pin<&'a mut Self>,
        mut context: pin::Pin<&mut context::Context<'_, 'd>>,
        first: &mut bool,
    ) -> Option<Done<'a, F, O>>
    where
        F: abi::Fiber<'d, Output = O>,
    {
        match self.state {
            State::Vacant => None,
            State::Staged => Some(unsafe { Done::exact(self) }),
            State::Live => {
                // SAFETY: the selected state retains this original pinned child.
                let mut live = unsafe { Live::exact(self) };
                let fiber = unsafe { context::raw::Live::new(live.fiber()) };
                let poll = if mem::replace(first, false) {
                    // SAFETY: only the first live child inherits the admission.
                    unsafe { fiber.delegate(context.as_mut()) }
                } else {
                    fiber.poll(context.as_mut())
                };
                match poll {
                    Poll::Pending => None,
                    Poll::Ready(output) => Some(live.complete(output)),
                }
            }
        }
    }

    pub(crate) const fn vacant() -> Self {
        Self {
            state: State::Vacant,
            value: Value { vacant: () },
        }
    }

    pub(crate) const fn new(fiber: F) -> Self {
        Self {
            state: State::Live,
            value: Value {
                fiber: ManuallyDrop::new(fiber),
            },
        }
    }

    pub(crate) fn live(self: pin::Pin<&mut Self>) -> Option<Live<'_, F, O>> {
        if self.state != State::Live {
            return None;
        }
        // SAFETY: this state selects the original initialized pinned fiber.
        Some(unsafe { Live::exact(self) })
    }

    pub(crate) fn done(self: pin::Pin<&mut Self>) -> Option<Done<'_, F, O>> {
        if self.state != State::Staged {
            return None;
        }
        // SAFETY: this state selects the original initialized output.
        Some(unsafe { Done::exact(self) })
    }

    /// # Safety
    /// The exclusive owner must retain this slot's live, pinned fiber.
    unsafe fn vacate(&mut self) {
        // SAFETY: the caller retains the initialized pinned fiber.
        unsafe { self.value.drop_fiber() };
        self.value.vacant = ();
        self.state = State::Vacant;
    }
}

impl<F, O> Drop for Task<F, O> {
    fn drop(&mut self) {
        match self.state {
            State::Vacant => {}
            // SAFETY: Live selects the initialized fiber, which is not moved.
            State::Live => unsafe { self.value.drop_fiber() },
            // SAFETY: Staged selects the initialized output.
            State::Staged => unsafe { ManuallyDrop::drop(&mut self.value.output) },
        }
    }
}

/// Exclusive access to one entry with no initialized fiber or output.
#[repr(transparent)]
pub(in crate::task) struct Vacant<'a, F, O> {
    slot: &'a mut Task<F, O>,
}

impl<'a, F, O> Vacant<'a, F, O> {
    /// # Safety
    /// This exact table entry must have no initialized fiber or output;
    /// its bounded index alone does not prove that phase.
    pub(in crate::task) unsafe fn new<'d, const N: usize>(
        table: &'a mut slots::Table<'d, F, O, N>,
        index: slots::Index<N>,
    ) -> Self {
        // SAFETY: Index<N> is in bounds; the enclosing owner proves vacancy.
        // This capability retains the exact exclusive entry until consumption.
        let slot = unsafe { table.slots.get_unchecked_mut(index.get()) };
        Self { slot }
    }

    pub(in crate::task) fn insert(self, fiber: F) {
        self.slot.value.fiber = ManuallyDrop::new(fiber);
        self.slot.state = slots::State::Live;
    }
}

const _: () = {
    assert!(mem::size_of::<Vacant<'static, (), ()>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Vacant<'static, (), ()>>>() == mem::size_of::<usize>());
};
