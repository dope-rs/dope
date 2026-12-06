use o3::base::num::bounded;
use o3::{
    alloc,
    depot::{self, index::Initialized},
};
use std::{borrow::BorrowMut, collections, mem, time};

use crate::proto::{datagram::Size, param, recovery::numbers};
use crate::stream::Recv;
use crate::wire::varint;
use crate::wire::{frame, packet, stream::Initiator};
use packet::header::widths;

mod error;
pub use error::{Error, timing::Timing};
pub mod id;
pub mod life;
mod machine;
pub mod output;
pub mod scope;
pub mod stream;
pub mod wire;

pub(in crate::conn) use machine::Protocol;
pub(crate) use machine::Reset;
pub use machine::{Machine, packets::Packets};
use wire::{ingress::frames::record, scratch};

/// The retained owner and exact key prove initialization in one operation plane.
type Selected<O, K, P> = depot::raw::Proof<(O, K), Initialized<P>>;

pub(in crate::conn) struct ReceiveState<B: Recv> {
    pub(in crate::conn) packet_numbers: numbers::Spaces,
    pub(in crate::conn) crypto: record::Spaces,
    pub(in crate::conn) datagrams: collections::VecDeque<B>,
    pub(in crate::conn) datagram_capacity: bounded::Usize<{ crate::conn::MAX_QUEUE_CAPACITY }>,
    pub(in crate::conn) local_max_datagram_frame_size: Option<u64>,
}

pub(in crate::conn) struct Scratch {
    pub(in crate::conn) frames: Vec<u8>,
    pub(in crate::conn) header: Vec<u8>,
}

pub struct PeerState<const TRACKED: usize = 1> {
    pub local: Initiator,
    pub(in crate::conn) application_timeout: bool,
    pub(in crate::conn) reconcile: Effects<TRACKED>,
    pub transport_params: Option<param::Set>,
    pub(in crate::conn) local_max_idle_ms: u64,
    pub(in crate::conn) application_deadline: Option<time::Instant>,
}

/// Strength of one connection-to-mux deadline projection.
/// `Earlier` is monotonic; `Exact` repairs later or removed timers.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum DeadlineMode {
    Earlier,
    Exact,
}

/// Effect of replacing the one app-owned connection deadline.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mutation {
    Unchanged,
    Replaced,
    Cleared,
}

#[repr(transparent)]
pub(crate) struct Effects<const TRACKED: usize = 1, T = u8>([T; TRACKED]);

impl<const TRACKED: usize> Default for Effects<TRACKED> {
    fn default() -> Self {
        Self([0; TRACKED])
    }
}

impl Effects {
    pub(crate) const ROUTING: u8 = 1 << 0;
    pub(crate) const NOTIFY: u8 = 1 << 1;
    pub(crate) const OUTPUT: u8 = 1 << 2;
    const DEADLINE_EARLIER: u8 = 1 << 3;
    const APPLICATION_DIRTY: u8 = 1 << 4;
    const APPLICATION_READY: u8 = 1 << 5;
    pub(crate) const EARLY_DATA_REJECTED: u8 = 1 << 6;
    pub(in crate::conn) const DEADLINE_EXACT: u8 = 1 << 7;
    const DEADLINE_MASK: u8 = Self::DEADLINE_EARLIER | Self::DEADLINE_EXACT;
    const PLANES: u8 = Self::ROUTING | Self::NOTIFY | Self::OUTPUT | Self::DEADLINE_MASK;
    const SIGNALS: u8 = Self::EARLY_DATA_REJECTED;
    pub(crate) const STREAMS: u8 = Self::NOTIFY | Self::OUTPUT | Self::DEADLINE_EARLIER;
    pub(crate) const TRANSMIT: u8 = Self::OUTPUT | Self::DEADLINE_EARLIER;
    pub(crate) const SCHEDULER: u8 = Self::OUTPUT | Self::DEADLINE_EXACT;
    pub(crate) const RECOVERY: u8 = Self::SCHEDULER;
    pub(crate) const PATH: u8 = Self::ROUTING | Self::OUTPUT | Self::DEADLINE_EXACT;
    pub(crate) const LIFECYCLE: u8 = Self::NOTIFY | Self::OUTPUT | Self::DEADLINE_EXACT;

    pub(crate) const fn contains(&self, bits: u8) -> bool {
        self.0[0] & bits != 0
    }

    pub(crate) const fn deadline(&self) -> Option<DeadlineMode> {
        if self.contains(Self::DEADLINE_EXACT) {
            Some(DeadlineMode::Exact)
        } else if self.contains(Self::DEADLINE_EARLIER) {
            Some(DeadlineMode::Earlier)
        } else {
            None
        }
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.0[0] == 0
    }

    pub(crate) const fn ready(&self) -> Option<bool> {
        if self.contains(Self::APPLICATION_DIRTY) {
            Some(self.contains(Self::APPLICATION_READY))
        } else {
            None
        }
    }

    fn take(&mut self) -> Self {
        let bits = self.0[0];
        if bits != 0 {
            self.0[0] = 0;
        }
        Self([bits])
    }

    fn remove(&mut self, bits: u8) {
        self.0[0] &= !bits;
    }
}

impl<const TRACKED: usize, T: BorrowMut<u8>> Effects<TRACKED, T> {
    pub(in crate::conn) fn insert(&mut self, bits: u8) {
        for current in &mut self.0 {
            *BorrowMut::<u8>::borrow_mut(current) |= bits;
        }
    }
}

impl<const TRACKED: usize> Effects<TRACKED> {
    pub(in crate::conn) fn as_mut(&mut self) -> Effects<TRACKED, &mut u8> {
        Effects(self.0.each_mut())
    }

    pub(crate) const fn none() -> Self {
        Self([0; TRACKED])
    }

    pub(crate) const fn from_bits(bits: u8) -> Self {
        Self(
            [bits & (Effects::PLANES
                | Effects::APPLICATION_DIRTY
                | Effects::APPLICATION_READY
                | Effects::SIGNALS); TRACKED],
        )
    }

    pub(crate) const fn initial() -> Self {
        Self([Effects::PLANES; TRACKED])
    }

    pub(in crate::conn) fn project(&mut self, update: DeadlineMode) {
        self.insert(match update {
            DeadlineMode::Earlier => Effects::DEADLINE_EARLIER,
            DeadlineMode::Exact => Effects::DEADLINE_EXACT,
        });
    }

    pub(crate) fn set_ready(&mut self, ready: bool) {
        for current in &mut self.0 {
            *current |= Effects::APPLICATION_DIRTY;
            if ready {
                *current |= Effects::APPLICATION_READY;
            } else {
                *current &= !Effects::APPLICATION_READY;
            }
        }
    }

    pub(crate) fn merge(&mut self, later: Self) {
        if let Some(&later) = later.0.first() {
            self.insert(later & (Effects::PLANES | Effects::SIGNALS));
            if later & Effects::APPLICATION_DIRTY != 0 {
                self.set_ready(later & Effects::APPLICATION_READY != 0);
            }
        }
    }
}

/// Bounded scratch storage for one serialized receive lane.
pub struct Workspace {
    pub(in crate::conn) storage: scratch::Scratch,
}

impl Workspace {
    pub fn try_new() -> Result<Self, alloc::Error> {
        Ok(Self {
            storage: scratch::Scratch::try_new()?,
        })
    }
}

pub(crate) const MIN_INITIAL_LEN: usize = Size::MIN.get() as usize;
pub(crate) const TAG_LEN: usize = packet::TAG_LEN;
pub(crate) const MAX_PACKET_NUMBER_LEN: u8 = widths::MAX_LEN;
const STREAM_FRAME_OVERHEAD: usize = 25;
const PACKET_JOURNAL_CAPACITY: usize = 4096;
const CRYPTO_JOURNAL_CAPACITY: usize = 4096;
const CONTROL_JOURNAL_CAPACITY: usize = 8192;
const STREAM_JOURNAL_CAPACITY: usize = 1024;
const PACKET_CONTROL_CAPACITY: usize = 16;
const RECOVERY_STREAM_LIMIT: usize = 16;
const STREAM_SCHEDULE_CAPACITY: usize = 256;
const STREAM_SCHEDULE_WORK_LIMIT: usize = 256;
const MAX_PATH_TOKENS: usize = 64;
pub(crate) const MAX_FRAMES_PER_PACKET: usize = 256;
/// Bound for generated ACK gaps and ranges that each occupy at most two bytes.
const MAX_GENERATED_ACK_FRAME_BYTES: usize =
    1 + 8 + 1 + 2 + 2 + frame::MAX_ADDITIONAL_ACK_RANGES * 4;
pub(crate) const MAX_BATCH_PACKETS: usize = 64;
const MAX_QUEUE_CAPACITY: usize = 65_536;
const MAX_STREAMS: u64 = 65_536;

pub(crate) const MAX_STREAM_COUNT: u64 = 1 << 60;
const MAX_FLOW_CONTROL_CREDIT: u64 = 1 << 30;
pub(crate) const MAX_ACTIVE_CONNECTION_IDS: usize = 8;
pub(crate) const MAX_PACKET_NUMBER: u64 = widths::MAX;
const MAX_PENDING_RETIRE_CONNECTION_IDS: usize = 64;
const INTERNAL_ERROR: varint::VarInt = varint::VarInt::from_u8(0x1);
const APPLICATION_ERROR: varint::VarInt = varint::VarInt::from_u8(0x0c);
const KEY_UPDATE_ERROR: varint::VarInt = varint::VarInt::from_u8(0x0e);
const AEAD_LIMIT_REACHED: varint::VarInt = varint::VarInt::from_u8(0x0f);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Handshaking,
    Established,
    /// Application access has ended; retained keys can repeat CONNECTION_CLOSE.
    Closing,
    /// Application access has ended; retained routes silently discard packets.
    Draining,
    /// Terminal retention has ended and the transport can be reclaimed.
    Closed,
}

impl State {
    pub const fn is_opening(self) -> bool {
        matches!(self, Self::Handshaking)
    }

    pub const fn is_ready(self) -> bool {
        matches!(self, Self::Established)
    }

    pub const fn is_closed(self) -> bool {
        matches!(self, Self::Closed)
    }

    pub const fn is_closing(self) -> bool {
        matches!(self, Self::Closing | Self::Draining | Self::Closed)
    }
}

/// QUIC packet-number space and its matching protection epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Epoch {
    Initial = 0,
    Handshake = 1,
    Application = 2,
}

impl Epoch {
    pub const ALL: [Self; 3] = [Self::Initial, Self::Handshake, Self::Application];

    pub(crate) const fn bind<T>(self, values: &[T; 3]) -> &T {
        match self {
            Self::Initial => &values[0],
            Self::Handshake => &values[1],
            Self::Application => &values[2],
        }
    }

    pub(crate) fn bind_mut<T>(self, values: &mut [T; 3]) -> &mut T {
        match self {
            Self::Initial => &mut values[0],
            Self::Handshake => &mut values[1],
            Self::Application => &mut values[2],
        }
    }
}

const _: () = assert!(MAX_FRAMES_PER_PACKET == 1usize << u8::BITS);
const _: () = {
    type Baseline = (bool, bool, Option<param::Set>, u64, Option<time::Instant>);

    assert!(Effects::STREAMS & Effects::ROUTING == 0);
    assert!(Effects::TRANSMIT & (Effects::ROUTING | Effects::NOTIFY) == 0);
    assert!(Effects::PATH & Effects::ROUTING != 0);
    assert!(mem::size_of::<Epoch>() == 1);
    assert!(mem::size_of::<Effects>() == 1);
    assert!(mem::size_of::<Effects<0>>() == 0);
    assert!(mem::size_of::<Effects<0, &mut u8>>() == 0);
    assert!(mem::size_of::<Effects<1, &mut u8>>() == mem::size_of::<&mut u8>());
    assert!(mem::size_of::<DeadlineMode>() == 1);
    assert!(!mem::needs_drop::<DeadlineMode>());
    assert!(!mem::needs_drop::<Effects>());
    assert!(mem::size_of::<PeerState>() == mem::size_of::<Baseline>());
    assert!(mem::align_of::<PeerState>() == mem::align_of::<Baseline>());
};
const _: () = assert!(mem::size_of::<Workspace>() == mem::size_of::<scratch::Scratch>());
