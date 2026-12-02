use std::time;

use crate::{
    conn::{self, id, life::options, wire::path::local::Assigned},
    proto::{datagram::Size, path::Peer},
    runtime::{mux, routing::LocalRoute as _},
    stream,
};
use mux::{auth, manage, router};
use o3::{
    alloc::raw::Block,
    base::marker::ThreadBound,
    depot::{
        capacity, heap,
        queue::{
            indexed::{
                lanes,
                planes::{self, groups},
            },
            links,
        },
    },
    mem,
};
use router::drive;

/// Endpoint identity, local route, and entropy auth fixed at construction.
pub(crate) struct Binding<'d, A: auth::Mode<'d, DOMAIN>, const DOMAIN: u8> {
    pub(crate) domain: id::Domain<A::Identity, DOMAIN>,
    pub(crate) route: A::LocalRoute,
    pub(crate) issuer: A::Random,
    pub(crate) opening_lifetime: Option<o3::base::time::Positive>,
}

impl<'d, A: auth::Mode<'d, DOMAIN>, const DOMAIN: u8> Binding<'d, A, DOMAIN> {
    pub(crate) fn packet_cap(&self, options: &options::Options, out: usize) -> Option<Size> {
        let overhead = self
            .route
            .prefix()
            .map_or(0, |prefix| usize::from(prefix.extent().get()));
        Size::new(options.packet_max().min(out.checked_sub(overhead)?) as u32)
    }
}

pub struct State<'d, A: auth::Mode<'d, DOMAIN>, C, const DOMAIN: u8, B: stream::Recv> {
    pub(crate) binding: Binding<'d, A, DOMAIN>,
    pub(crate) entries: Vec<
        planes::Node<
            mem::raw::Storage<router::Slot<'d, C, DOMAIN, B, A::Session>, router::Epoch>,
            { mux::QUEUE_PLANES },
        >,
    >,
    pub(crate) queues: [links::raw::Chain<u32>; mux::QUEUE_PLANES],
    pub(in crate::runtime) priority: Block<
        heap::raw::Capacity<
            (links::Index, time::Instant),
            u32,
            (),
            capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        >,
        u32,
    >,
    pub(crate) records: lanes::runtime::Fifo<
        conn::wire::path::reset::Token,
        groups::Rows<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 2>,
        groups::Buckets<capacity::Limit<{ mux::MAX_CONNECTIONS }>, 4>,
        links::raw::List,
    >,
    pub(crate) cids: Box<[links::raw::List]>,
    pub(crate) cid_hash: dope::runtime::random::HashSeed,
    pub(crate) reset_hash: dope::runtime::random::HashSeed,
    pub(crate) active: u32,
    pub(in crate::runtime) retained: u32,
    pub(crate) flush_blocked: usize,
    pub(in crate::runtime) flush_bytes: usize,
    pub(in crate::runtime) _thread: ThreadBound,
    pub(crate) outgoing: mux::output::Storage,
    pub(in crate::runtime) drive: drive::State,
    pub(crate) receive_workspace: conn::Workspace,
    pub(in crate::runtime) lifecycle: manage::State,
}

pub(crate) struct Slot<'d, C, const DOMAIN: u8, B: stream::Recv, T> {
    pub(crate) conn: conn::Machine<'d, DOMAIN, B>,
    pub(crate) alias: mem::raw::Storage<Assigned>,
    pub(crate) tls: Option<T>,
    pub(crate) connection: Option<C>,
    pub(crate) peer_addr: Peer,
    pub(crate) max_packet_bytes: Size,
    pub(crate) flags: Flags,
}

pub(crate) struct Flags {
    pub(crate) notification: Notification,
    pub(crate) first_flush: bool,
    pub(crate) stream_first: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Notification {
    Pending,
    Ready,
    Retained,
}

impl<'d, C, const DOMAIN: u8, B: stream::Recv, T> Slot<'d, C, DOMAIN, B, T> {
    pub(crate) fn new(
        conn: conn::Machine<'d, DOMAIN, B>,
        tls: Option<T>,
        app: C,
        peer: Peer,
        limit: Size,
    ) -> Self {
        Self {
            conn,
            alias: mem::raw::Storage::new(()),
            tls,
            connection: Some(app),
            peer_addr: peer,
            max_packet_bytes: limit,
            flags: Flags {
                notification: Notification::Pending,
                first_flush: true,
                stream_first: false,
            },
        }
    }
}

#[derive(Default)]
pub(crate) struct Epoch {
    generation: u32,
    used: bool,
}

impl Epoch {
    pub(crate) const fn get(&self) -> u32 {
        self.generation
    }

    pub(crate) fn matches(&self, epoch: u32) -> bool {
        self.used && self.generation == epoch
    }

    pub(crate) fn next(&self) -> Option<u32> {
        if self.used {
            self.generation.checked_add(1)
        } else {
            Some(0)
        }
    }

    pub(crate) fn issue(&mut self) -> u32 {
        // The private FREE front retains next() admission until this write.
        self.generation = self.generation.wrapping_add(u32::from(self.used));
        self.used = true;
        self.generation
    }
}
