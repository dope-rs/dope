use crate::conn::output::journals::stack;
use crate::conn::stream::state::transmit::log::NodeTag;
use o3::depot::arena::slab::key;

use crate::conn;
use crate::conn::output::Count;
use crate::conn::output::control::revision;
use crate::conn::output::journals::{self, controls, streams};

pub(in crate::conn) struct Pools {
    pub(super) controls: stack::raw::Slab<revision::Key, controls::Tag>,
    pub(super) streams: stack::raw::Slab<key::Handle<NodeTag>, streams::Tag>,
}

impl Pools {
    pub(in crate::conn::output::journals) fn new(controls: u16, streams: u16) -> Self {
        Self {
            controls: stack::raw::Slab::with_limit(controls),
            streams: stack::raw::Slab::with_limit(streams),
        }
    }

    pub(in crate::conn::output) fn budget(&self) -> journals::Demand {
        journals::Demand {
            controls: Count::limit(
                self.controls
                    .available()
                    .saturating_sub(conn::PACKET_CONTROL_CAPACITY)
                    .min(conn::PACKET_CONTROL_CAPACITY),
            ),
            streams: Count::limit(
                self.streams
                    .available()
                    .saturating_sub(conn::RECOVERY_STREAM_LIMIT),
            ),
        }
    }

    pub(in crate::conn::output) fn has_room(&self, controls: usize, streams: usize) -> bool {
        self.controls.available() >= controls && self.streams.available() >= streams
    }

    pub(in crate::conn::output::journals) fn resident(&self) -> usize {
        self.controls.bytes().saturating_add(self.streams.bytes())
    }
}

const _: () = assert!(size_of::<Pools>() == 4 * size_of::<usize>());

pub(in crate::conn) mod raw;
