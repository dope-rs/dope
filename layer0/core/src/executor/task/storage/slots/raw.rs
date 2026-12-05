use core::{mem, mem::ManuallyDrop, pin, pin::Pin, ptr, task::Poll};
use o3::depot::array;

use crate::executor::task::{Fiber, batch, context, group};

/// Exact phase of the value retained by one task slot.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum State {
    Live,
    Staged,
    Vacant,
}

/// One pinned task that retains its completed output until consumption.
pub(crate) struct Entry<F, O> {
    state: State,
    value: Value<F, O>,
}

union Value<F, O> {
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
    slot: pin::Pin<&'a mut Entry<F, O>>,
}

impl<'a, F, O> Live<'a, F, O> {
    /// # Safety
    /// This exact exclusive slot must retain its live pinned fiber.
    pub(crate) unsafe fn exact(slot: pin::Pin<&'a mut Entry<F, O>>) -> Self {
        Self { slot }
    }

    pub(crate) fn fiber(&mut self) -> pin::Pin<&mut F> {
        Live {
            slot: self.slot.as_mut(),
        }
        .into_fiber()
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
    slot: pin::Pin<&'a mut Entry<F, O>>,
}

impl<'a, F, O> Done<'a, F, O> {
    /// # Safety
    /// This exact slot must contain its initialized terminal output.
    pub(in crate::executor::task) unsafe fn exact(slot: pin::Pin<&'a mut Entry<F, O>>) -> Self {
        Self { slot }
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

impl<F, O> Entry<F, O> {
    pub(crate) fn poll<'a, 'd>(
        self: pin::Pin<&'a mut Self>,
        context: &mut context::Context<'_, 'd>,
        first: &mut bool,
    ) -> Option<Done<'a, F, O>>
    where
        F: Fiber<'d, Output = O>,
    {
        match self.state {
            State::Vacant => None,
            State::Staged => Some(unsafe { Done::exact(self) }),
            State::Live => {
                // SAFETY: the selected state retains this original pinned child.
                let mut live = unsafe { Live::exact(self) };
                if !mem::replace(first, false) {
                    let context::Continue::Permit(_permit) = context.try_continue() else {
                        return None;
                    };
                }
                let poll = F::poll(context::PollCall {
                    fiber: live.fiber(),
                    context,
                });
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

    /// # Safety
    /// The exclusive owner must retain this slot's live, pinned fiber.
    unsafe fn vacate(&mut self) {
        // SAFETY: the caller retains the initialized pinned fiber.
        unsafe { self.value.drop_fiber() };
        self.value.vacant = ();
        self.state = State::Vacant;
    }
}

impl<F, O> Drop for Entry<F, O> {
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

pub(in crate::executor::task) fn insert<F, O>(slot: batch::Vacant<'_, F, O>, fiber: F) {
    // SAFETY: the batch lends its next unpinned vacant entry, with no payload to drop.
    unsafe { ptr::write(slot.into_slot(), Entry::new(fiber)) };
}

pub(in crate::executor::task) fn live<F, O>(slot: batch::Running<'_, F, O>) -> Live<'_, F, O> {
    // SAFETY: the first poll owns an admitted fiber; a resumed or cancelled registration
    // belongs to its exact still-live entry, before the fiber is dropped in place.
    unsafe { Live::exact(slot.into_slot()) }
}

pub(in crate::executor::task) fn prefix<T, const N: usize>(
    items: Pin<&mut [T; N]>,
    len: array::Len<N>,
) -> impl Iterator<Item = Pin<&mut T>> {
    // SAFETY: the borrowed prefix stays in place for every disjoint element loan.
    unsafe { len.prefix_mut(items.get_unchecked_mut()) }
        .iter_mut()
        .map(|item| unsafe { Pin::new_unchecked(item) })
}

pub(in crate::executor::task) fn outputs<F, O, const N: usize>(
    complete: batch::Completed<'_, F, O, N>,
) -> array::IntoIter<O, N> {
    let (mut entries, len) = complete.into_parts();
    array::Vec::from_fn(len, |position| {
        // SAFETY: completion owns this pinned table's staged prefix. Each position is visited once.
        let entry = unsafe {
            entries
                .as_mut()
                .map_unchecked_mut(|items| position.get_mut(items))
        };
        unsafe { Done::exact(entry) }.take()
    })
    .into_iter()
}

pub(in crate::executor::task) fn member<F>(slot: group::Live<'_, F>) -> Pin<&mut F> {
    // SAFETY: group membership or a matched registered wake proves the pinned fiber is live.
    unsafe {
        slot.into_slot()
            .map_unchecked_mut(|value| value.assume_init_mut())
    }
}

pub(in crate::executor::task) fn discard<F>(slot: group::Live<'_, F>) {
    // SAFETY: the exclusively owned fiber has been removed from scheduling and drops in place.
    unsafe { slot.into_slot().get_unchecked_mut().assume_init_drop() };
}
