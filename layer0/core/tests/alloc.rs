pub mod common;
mod network;
mod pools;
mod storage;
mod wait;

use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
