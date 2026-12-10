use crate::conn::output::{journals::table, transmit::permit::timer};
use o3::base::num::bounded;
use std::collections;
use std::num::NonZero;
use std::ops::ControlFlow;
use std::time;

mod cc;
pub mod control;
mod count;
pub(in crate::conn) mod delivery;
mod derived;
pub(in crate::conn) mod journals;
pub mod recovery;
pub mod transmit;

pub use count::Count;
pub(super) use derived::Derived;

use crate::errors;
use crate::proto::datagram::Size;
use crate::proto::recovery::{RttTracker, numbers, pmtud};

use crate::conn::life::options::capacity;
use crate::conn::life::status::phase::Close;
use crate::conn::wire::{path::address::state, tls::ciphers};
use crate::conn::{self, Epoch, State, Timing};
use crate::wire::stream::Initiator;

pub(super) struct Setup {
    pub(super) packet_journal_capacity: capacity::Capacity<capacity::Packet>,
    pub(super) control_journal_capacity: capacity::Capacity<capacity::Control>,
    pub(super) stream_journal_capacity: capacity::Capacity<capacity::Stream>,
    pub(super) max_pmtu: Size<{ pmtud::MAX_PMTU }>,
    pub(super) pending_datagrams_capacity: bounded::Usize<{ crate::conn::MAX_QUEUE_CAPACITY }>,
    pub(super) peer_address_validated: bool,
}

pub struct Egress {
    pub(super) derived: Derived,
    pub recovery: Recovery,
    pub cc: cc::State,
    pub datagrams: Datagram,
    pub lifecycle: Lifecycle,
    pub activity: Activity,
}

pub struct Recovery {
    pub(super) spaces: [numbers::PnSpace; 3],
    pub rtt: RttTracker,
    pub(super) timer: Timer,
    pub(super) probe: Probe,
    pub(super) peer_max_ack_delay: time::Duration,
    pub(super) streaks: [recovery::Streak; 3],
    pub packet_journals: table::Table,
}

pub(super) struct Timer {
    pub(super) idle: Option<time::Instant>,
    pub(super) loss: Option<time::Instant>,
    pub(super) pto_epoch: Option<Epoch>,
}

pub(super) struct Probe {
    pub(super) count: PtoCount,
    pub(super) allowance: Allowance,
    pub(super) epoch: Option<Epoch>,
}

pub(super) enum Consumption {
    Exhausted,
    Remaining,
    Drained,
}

#[derive(Clone, Copy, Default)]
#[repr(u8)]
pub(super) enum Allowance {
    #[default]
    Empty,
    One,
    Two,
}

impl Allowance {
    pub(super) const fn is_armed(self) -> bool {
        !matches!(self, Self::Empty)
    }

    pub(super) fn arm(&mut self) {
        *self = Self::Two;
    }

    pub(super) fn clear(&mut self) {
        *self = Self::Empty;
    }

    pub(super) fn consume(&mut self) -> Consumption {
        match self {
            Self::Empty => Consumption::Exhausted,
            Self::One => {
                *self = Self::Empty;
                Consumption::Drained
            }
            Self::Two => {
                *self = Self::One;
                Consumption::Remaining
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
#[repr(transparent)]
pub(super) struct PtoCount(u8);

impl PtoCount {
    const MAX: u8 = 16;

    pub(super) fn increment(&mut self) {
        if self.0 < Self::MAX {
            self.0 += 1;
        }
    }

    pub(super) fn reset(&mut self) {
        self.0 = 0;
    }

    pub(super) const fn backoff(self) -> u32 {
        1u32 << self.0
    }
}

pub struct Datagram {
    pub(super) pending_datagrams: collections::VecDeque<Vec<u8>>,
    pub(super) pending_datagrams_capacity: bounded::Usize<{ crate::conn::MAX_QUEUE_CAPACITY }>,
    bytes: usize,
}

impl Datagram {
    pub fn len(&self) -> usize {
        self.pending_datagrams.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pending_datagrams.is_empty()
    }

    pub(in crate::conn) fn try_push(
        &mut self,
        datagram: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        if self.pending_datagrams.len() >= self.pending_datagrams_capacity.get() {
            return Err(errors::SendFailure::Full(datagram));
        }
        let Some(next) = self.bytes.checked_add(datagram.len()) else {
            return Err(errors::SendFailure::Full(datagram));
        };
        if let Err(error) = self.pending_datagrams.try_reserve(1) {
            return Err(errors::SendFailure::Admission(
                datagram,
                transmit::Admission::Datagrams(error),
            ));
        }
        self.pending_datagrams.push_back(datagram);
        self.bytes = next;
        Ok(())
    }

    pub(in crate::conn) fn pop_front(&mut self) -> Option<Vec<u8>> {
        let len = self.pending_datagrams.front()?.len();
        let next = self.bytes.checked_sub(len)?;
        let datagram = self.pending_datagrams.pop_front()?;
        self.bytes = next;
        Some(datagram)
    }

    pub(in crate::conn) fn clear(&mut self) {
        self.pending_datagrams = collections::VecDeque::new();
        self.bytes = 0;
    }

    pub(in crate::conn) const fn bytes(&self) -> usize {
        self.bytes
    }
}

pub struct Lifecycle {
    pub pending_close: Option<Close>,
    /// Fixed Opening or Closing/Draining deadline, selected by `state`.
    pub(super) deadline: Option<time::Instant>,
    close_stride: NonZero<u32>,
    close_remaining: u32,
    pub state: State,
    pub(super) sent_initial: bool,
    pub handshake_confirmed: bool,
}

impl Lifecycle {
    pub(super) fn close(&self) -> Option<&Close> {
        (self.state == State::Closing && self.close_remaining == 0)
            .then_some(self.pending_close.as_ref())
            .flatten()
    }

    pub(super) fn close_sent(&mut self) {
        self.close_remaining = self.close_stride.get();
        self.close_stride = self
            .close_stride
            .saturating_mul(NonZero::<u32>::MIN.saturating_add(1));
    }

    pub(super) fn received(&mut self) -> ControlFlow<()> {
        if self.state != State::Closing || self.close_remaining == 0 {
            return ControlFlow::Break(());
        }
        self.close_remaining -= 1;
        if self.close_remaining == 0 {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }
}

pub struct Activity {
    pub(in crate::conn) last_activity: Option<time::Instant>,
    pub amplification_received: u64,
    pub(in crate::conn) amplification_sent: u64,
    pub(in crate::conn) outer_amplification_received: u64,
    pub(in crate::conn) outer_amplification_sent: u64,
    pub(in crate::conn) ack_eliciting_sent_since_last_receive: bool,
    pub peer_address_validated: bool,
}

pub(crate) struct AmpSent {
    inner: u64,
    outer: u64,
    bytes: NonZero<usize>,
}

pub(in crate::conn) enum AmpError {
    Inner,
    Outer,
}

impl Activity {
    pub(super) fn new(valid: bool) -> Self {
        Self {
            last_activity: None,
            amplification_received: 0,
            amplification_sent: 0,
            outer_amplification_received: 0,
            outer_amplification_sent: 0,
            ack_eliciting_sent_since_last_receive: false,
            peer_address_validated: valid,
        }
    }

    pub(in crate::conn) fn credit(valid: bool, received: u64, sent: u64) -> u64 {
        if valid {
            return u64::MAX;
        }
        received.saturating_mul(3).saturating_sub(sent)
    }

    pub(in crate::conn::output) fn available(&self, path: &state::State) -> u64 {
        if self.peer_address_validated {
            return u64::MAX;
        }
        let inner = Self::credit(false, self.amplification_received, self.amplification_sent);
        let outer = Self::credit(
            false,
            self.outer_amplification_received,
            self.outer_amplification_sent,
        );
        inner.min(outer.saturating_sub(path.overhead() as u64))
    }

    pub(in crate::conn::output) fn limit(&self, path: &state::State, max: usize) -> Option<usize> {
        let max = max.min(usize::try_from(self.available(path)).unwrap_or(usize::MAX));
        (max != 0).then_some(max)
    }

    fn charge(&self, bytes: NonZero<usize>, received: u64, sent: u64) -> Option<u64> {
        let bytes = u64::try_from(bytes.get()).ok()?;
        if self.peer_address_validated {
            Some(sent)
        } else if bytes <= Self::credit(false, received, sent) {
            Some(sent + bytes)
        } else {
            None
        }
    }

    pub(in crate::conn) fn plan_amp(
        &self,
        bytes: NonZero<usize>,
        overhead: usize,
    ) -> Result<AmpSent, AmpError> {
        let inner = self
            .charge(bytes, self.amplification_received, self.amplification_sent)
            .ok_or(AmpError::Inner)?;
        let bytes = bytes.checked_add(overhead).ok_or(AmpError::Outer)?;
        let outer = self
            .charge(
                bytes,
                self.outer_amplification_received,
                self.outer_amplification_sent,
            )
            .ok_or(AmpError::Outer)?;
        Ok(AmpSent {
            inner,
            outer,
            bytes,
        })
    }

    pub(in crate::conn) fn commit_amp(&mut self, sent: AmpSent) -> usize {
        self.amplification_sent = sent.inner;
        self.outer_amplification_sent = sent.outer;
        sent.bytes.get()
    }
}

const _: () = assert!(std::mem::size_of::<AmpSent>() == 3 * std::mem::size_of::<u64>());

impl Egress {
    pub(super) fn new(setup: Setup) -> Self {
        Self {
            derived: Derived::default(),
            recovery: Recovery {
                spaces: Default::default(),
                rtt: RttTracker::default(),
                timer: Timer {
                    idle: None,
                    loss: None,
                    pto_epoch: None,
                },
                probe: Probe {
                    count: PtoCount::default(),
                    allowance: Allowance::default(),
                    epoch: None,
                },
                peer_max_ack_delay: time::Duration::ZERO,
                streaks: [recovery::Streak::default(); 3],
                packet_journals: table::Table::new(
                    setup.packet_journal_capacity,
                    setup.control_journal_capacity,
                    setup.stream_journal_capacity,
                ),
            },
            cc: cc::State::new(setup.max_pmtu),
            datagrams: Datagram {
                pending_datagrams: collections::VecDeque::new(),
                pending_datagrams_capacity: setup.pending_datagrams_capacity,
                bytes: 0,
            },
            lifecycle: Lifecycle {
                pending_close: None,
                deadline: None,
                close_stride: NonZero::<u32>::MIN,
                close_remaining: 0,
                state: State::Handshaking,
                sent_initial: false,
                handshake_confirmed: false,
            },
            activity: Activity::new(setup.peer_address_validated),
        }
    }
}

const _: () = assert!(std::mem::size_of::<journals::Packet>() == 40);
const _: () =
    assert!(std::mem::size_of::<Option<time::Instant>>() == std::mem::size_of::<time::Instant>());
/// Keeps split close variants within the former tagged-record layout.
const _: () =
    assert!(std::mem::size_of::<Close>() <= std::mem::size_of::<(bool, u64, u64, Vec<u8>)>());

impl Egress {
    pub(in crate::conn) fn try_terminal(
        &self,
        keys: &ciphers::State,
        now: time::Instant,
    ) -> Result<time::Instant, Timing> {
        let epoch = self.recovery.timer.pto_epoch.unwrap_or_else(|| {
            if self.lifecycle.handshake_confirmed && keys.has_write() {
                Epoch::Application
            } else if keys.long.handshake().is_some() {
                Epoch::Handshake
            } else {
                Epoch::Initial
            }
        });
        let ack = if epoch == Epoch::Application {
            self.recovery.peer_max_ack_delay
        } else {
            time::Duration::ZERO
        };
        let period = timer::try_period(&self.recovery.rtt, &self.recovery.probe, ack, None)?;
        Timing::try_deadline(now, Timing::try_mul(period, 3)?)
    }

    pub(in crate::conn) fn try_idle<const TRACKED: usize>(
        &self,
        peer: &conn::PeerState<TRACKED>,
        last: Option<time::Instant>,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<Option<time::Instant>, Timing> {
        let Some(last) = last else {
            return Ok(None);
        };
        let peer_ms = peer
            .transport_params
            .as_ref()
            .map(|params| params.timing().idle_ms())
            .unwrap_or(0);
        let millis = match (peer.local_max_idle_ms, peer_ms) {
            (0, 0) => return Ok(None),
            (0, peer) => peer,
            (local, 0) => local,
            (local, peer) => local.min(peer),
        };
        let ack = if self.lifecycle.state == State::Established {
            self.recovery.peer_max_ack_delay
        } else {
            time::Duration::ZERO
        };
        let floor = Timing::try_mul(timer::try_pto(&self.recovery.rtt, ack, admitted)?, 3)?;
        Timing::try_deadline(last, time::Duration::from_millis(millis).max(floor)).map(Some)
    }

    pub(in crate::conn) fn try_prepare<const TRACKED: usize>(
        &mut self,
        keys: &ciphers::State,
        peer: &conn::PeerState<TRACKED>,
        now: time::Instant,
        changed: bool,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<(), Timing> {
        let (loss, epoch) = timer::try_loss(self, keys, peer.local, now, None, admitted)?;
        let idle = if changed {
            self.try_idle(peer, self.activity.last_activity, admitted)?
        } else {
            self.recovery.timer.idle
        };
        self.recovery.timer = Timer {
            loss,
            pto_epoch: epoch,
            idle,
        };
        Ok(())
    }

    pub(in crate::conn::output) fn try_datagram<const TRACKED: usize>(
        &self,
        keys: &ciphers::State,
        peer: &conn::PeerState<TRACKED>,
        now: time::Instant,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<Timer, Timing> {
        let (loss, epoch) = timer::try_loss(self, keys, peer.local, now, Some(now), admitted)?;
        let idle = if self.activity.ack_eliciting_sent_since_last_receive {
            self.recovery.timer.idle
        } else {
            self.try_idle(peer, Some(now), admitted)?
        };
        Ok(Timer {
            loss,
            pto_epoch: epoch,
            idle,
        })
    }

    pub(in crate::conn) fn try_update(
        &mut self,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
    ) -> Result<(), Timing> {
        let (loss, epoch) = timer::try_loss(self, keys, local, now, None, None)?;
        self.recovery.timer.loss = loss;
        self.recovery.timer.pto_epoch = epoch;
        Ok(())
    }

    pub(in crate::conn::output) fn is_validated(&self, local: Initiator) -> bool {
        matches!(local, Initiator::Server)
            || self.lifecycle.handshake_confirmed
            || Epoch::Handshake
                .bind(&self.recovery.spaces)
                .largest_acked
                .is_some()
    }
}
