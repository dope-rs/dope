use std::mem;

mod boundary;

pub(crate) use boundary::Boundary;

/// Evidence that packet protection consumed `T` and completed successfully.
#[repr(transparent)]
pub(crate) struct Protected<T>(T);

impl<T> Protected<T> {
    pub(super) const fn new(proof: T) -> Self {
        Self(proof)
    }

    pub(crate) const fn auth(&self) -> &T {
        &self.0
    }
}

pub struct Open;

pub(crate) struct Seal;

const _: () = assert!(mem::size_of::<Protected<u64>>() == mem::size_of::<u64>());
const _: () = assert!(!mem::needs_drop::<Protected<u64>>());
