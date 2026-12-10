use dope_core::io::transfer::progress::{self, State};
use std::{marker::PhantomData, ops::ControlFlow};

pub trait Completion: Sized {
    fn completed(credit: progress::raw::Confirmed) -> Self;

    /// # Safety
    /// This completion must come from the outstanding submission of `state`.
    unsafe fn advance(self, state: &mut State) -> ControlFlow<()>;
}

impl Completion for progress::raw::Confirmed {
    fn completed(credit: Self) -> Self {
        credit
    }

    unsafe fn advance(self, state: &mut State) -> ControlFlow<()> {
        // SAFETY: this native credit was admitted against a prefix of this cursor.
        unsafe { self.advance(state) }
    }
}

impl<S> Completion for PhantomData<S> {
    fn completed(_: progress::raw::Confirmed) -> Self {
        PhantomData
    }

    unsafe fn advance(self, state: &mut State) -> ControlFlow<()> {
        if state.is_empty() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}
