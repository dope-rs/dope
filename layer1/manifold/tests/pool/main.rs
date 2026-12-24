mod ask;
mod askers;
mod credit;
mod crowd;
mod dial;
mod far;
mod feed;
mod keep;
mod lane;
mod lean;
mod link;
mod own;
mod pools;
mod stand;
mod tag;
mod world;

use dope_test::alloc;

#[global_allocator]
static HEAP: alloc::Tracker = alloc::Tracker;
