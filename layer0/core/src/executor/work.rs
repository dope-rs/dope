use std::iter;

/// One generated finite work cycle.
pub trait Cycle: Copy + Eq {
    const SLOTS: usize;
    const FIRST: Self;

    fn next(self) -> Self;
}

impl Cycle for () {
    const SLOTS: usize = 1;
    const FIRST: Self = ();

    fn next(self) -> Self {
        self
    }
}

/// Persistent fair selection over one compile-time cycle.
/// Generated domains omit this type when fewer than two slots exist.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Arbiter<S: Cycle> {
    cursor: S,
}

impl<S: Cycle> Arbiter<S> {
    pub const SLOTS: usize = S::SLOTS;

    pub fn new() -> Self {
        Self { cursor: S::FIRST }
    }

    /// Takes the current slot and advances once.
    pub fn take(&mut self) -> S {
        let at = self.cursor;
        self.account(at);
        at
    }

    /// Finds the first ready slot without advancing the cursor.
    pub fn find(&self, mut ready: impl FnMut(S) -> bool) -> Option<S> {
        let mut at = self.cursor;
        iter::once(at)
            .chain((1..S::SLOTS).map(move |_index| {
                at = at.next();
                at
            }))
            .find(|&slot| ready(slot))
    }

    /// Advances past work completed as part of another selected transition.
    pub fn account(&mut self, done: S) {
        self.cursor = done.next();
    }
}

impl<S: Cycle> Default for Arbiter<S> {
    fn default() -> Self {
        Self::new()
    }
}
