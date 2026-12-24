mod accept;
mod attack;
mod common;
mod ends;
mod lanes;
mod load;
mod own;
mod pick;
mod rest;
mod settle;
mod short;
mod streams;
mod time;
mod tunnel;
mod turns;
mod wrap;

use dope_test::alloc;

#[global_allocator]
static HEAP: alloc::Tracker = alloc::Tracker;
