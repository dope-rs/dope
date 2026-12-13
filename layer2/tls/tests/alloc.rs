pub mod common;
mod count;

use dope_test::alloc::Tracker;

use crate::common::native::reentry::Reentrant;

#[global_allocator]
static ALLOCATOR: Tracker<Reentrant> = Tracker::observing::<Reentrant>();
