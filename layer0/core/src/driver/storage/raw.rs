use o3::buffer::storage::provided;
use std::iter;

/// # Safety
/// Roots borrow their original arenas. Exhaustion must reclaim each owner
/// and its outstanding charge exactly once.
pub unsafe trait Arenas {
    type Roots<'d>
    where
        Self: 'd;

    /// # Safety
    /// Exhaust the terminal after all issued and native access ends, while
    /// every paying budget is still live.
    unsafe fn enter(&mut self) -> (Self::Roots<'_>, impl Iterator<Item = ()> + '_);
}

// SAFETY: an empty generation has no external roots or reclamation.
unsafe impl Arenas for () {
    type Roots<'d> = ();

    unsafe fn enter(&mut self) -> ((), impl Iterator<Item = ()>) {
        ((), iter::empty())
    }
}

// SAFETY: o3 retains the typed items and refunds their original budgets.
unsafe impl<T, C> Arenas for provided::raw::Arena<T, C> {
    type Roots<'d>
        = provided::raw::Root<'d, T, C>
    where
        Self: 'd;

    unsafe fn enter(&mut self) -> (Self::Roots<'_>, impl Iterator<Item = ()> + '_) {
        // SAFETY: the enclosing generation owns the terminal through quiescence.
        let (root, terminal) = unsafe { self.enter_scope() };
        (root, terminal.map(drop))
    }
}

// SAFETY: the disjoint arenas end in reverse installation order.
unsafe impl<A: Arenas, B: Arenas> Arenas for (A, B) {
    type Roots<'d>
        = (A::Roots<'d>, B::Roots<'d>)
    where
        Self: 'd;

    unsafe fn enter(&mut self) -> (Self::Roots<'_>, impl Iterator<Item = ()> + '_) {
        // SAFETY: both exclusive borrows last for the same generation.
        let (left, first) = unsafe { self.0.enter() };
        let (right, last) = unsafe { self.1.enter() };
        ((left, right), last.chain(first))
    }
}
