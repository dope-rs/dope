use std::time;

use crate::{client, runtime::mux};
use client::protocol;
use o3::{
    alloc,
    base::marker::ThreadBound,
    depot::{capacity, heap, queue::links},
};

mod due;
mod endpoint;
mod raw;
mod retry;
pub(super) mod topology;

pub(super) use due::Due;

type Capacity = capacity::Limit<{ mux::MAX_CONNECTIONS }>;

#[derive(Clone, Copy)]
struct Bound {
    slot: client::SlotId,
    attempt: client::AttemptState,
    active: bool,
}

pub struct Lifecycle<'d, const DOMAIN: u8, B> {
    endpoints: alloc::raw::Block<
        heap::raw::Capacity<
            (links::Index, time::Instant),
            u32,
            endpoint::Endpoint<'d, DOMAIN>,
            Capacity,
        >,
        u32,
        std::ptr::NonNull<endpoint::Endpoint<'d, DOMAIN>>,
    >,
    control: links::raw::Chain<u32>,
    data: links::raw::Chain<u32>,
    active: u32,
    _thread: ThreadBound,
    handle_to_endpoint: Box<[Option<client::SlotId>]>,
    backoff: B,
    reconnect: bool,
    failure: Option<protocol::Failure>,
}
