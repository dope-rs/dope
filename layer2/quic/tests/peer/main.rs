mod anew;
mod app;
mod common;
mod cost;
mod dial;
mod flow;
mod hand;
mod hostile;
mod moved;
mod path;
mod port;
mod purse;
mod raw;
mod rough;
mod stream;
mod ticket;

use dope_test::alloc;

#[global_allocator]
static HEAP: alloc::Tracker = alloc::Tracker;
