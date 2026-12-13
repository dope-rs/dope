mod budget;
pub mod common;
mod driver;
mod storage;
mod task;

use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
