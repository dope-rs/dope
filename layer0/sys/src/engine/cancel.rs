use crate::io::reactor::Full;

/// Cancels the option chain owned by a live asynchronous tuning permit.
pub trait Cancel<S, P> {
    fn cancel(&mut self, permit: &P, slot: S) -> Result<(), Full>;
}
