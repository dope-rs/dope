pub mod common;
mod adr;
mod arn;
mod arp;
mod ast;
mod ats;

use dope_test::alloc::Tracker;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
