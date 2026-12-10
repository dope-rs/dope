mod remove;

pub use remove::Remove;

/// Removing the current thread's registered ring descriptor from the kernel.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Unregister;
