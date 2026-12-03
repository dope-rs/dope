use crate::conn::output::journals::table;
use std::collections;
use std::num::NonZero;
use std::time;

mod cc;
pub(in crate::conn) mod control;
mod count;
pub(in crate::conn) mod delivery;
mod derived;
pub(in crate::conn) mod journals;
pub mod recovery;
pub mod transmit;

pub use count::Count;
pub(super) use derived::Derived;

use crate::errors;
use crate::proto::recovery::{numbers, pmtud, rtt};

use crate::conn::life::{options, status::phase::Close};
use crate::conn::machine::storage::capacity;
use crate::conn::wire::tls::ciphers;
use crate::conn::{self, Epoch, State, Timing};
use crate::wire::stream::Initiator;

pub(super) struct Setup {
    pub(super) packet_journal_capacity: capacity::Capacity<capacity::Packet>,
    pub(super) control_journal_capacity: capacity::Capacity<capacity::Control>,
    pub(super) stream_journal_capacity: capacity::Capacity<capacity::Stream>,
    pub(super) max_pmtu: pmtud::Maximum,
    pub(super) pending_datagrams_capacity: options::Capacity,
    pub(super) peer_address_validated: bool,
}

pub(super) struct Egress {
    pub(super) derived: Derived,
    pub(super) recovery: Recovery,
    pub(super) cc: cc::State,
    pub(super) datagrams: Datagram,
    pub(super) lifecycle: Lifecycle,
    pub(super) activity: Activity,
}

pub(super) struct Recovery {
    pub(super) spaces: [numbers::PnSpace; 3],
    pub(super) rtt: rtt::RttTracker,
    pub(super) timer: Timer,
    pub(super) probe: Probe,
    pub(super) peer_max_ack_delay: time::Duration,
    pub(super) streaks: [recovery::Streak; 3],
    pub(super) packet_journals: table::Table,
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

pub(super) struct Datagram {
    pub(super) pending_datagrams: collections::VecDeque<Vec<u8>>,
    pub(super) pending_datagrams_capacity: options::Capacity,
    bytes: usize,
}

impl Datagram {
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

pub(super) struct Lifecycle {
    pub(super) pending_close: Option<Close>,
    /// Fixed Opening or Closing/Draining deadline, selected by `state`.
    pub(super) deadline: Option<time::Instant>,
    close_stride: NonZero<u32>,
    close_remaining: u32,
    pub(super) state: State,
    pub(super) sent_initial: bool,
    pub(super) handshake_confirmed: bool,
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

    pub(super) fn received(&mut self) -> bool {
        if self.state != State::Closing || self.close_remaining == 0 {
            return false;
        }
        self.close_remaining -= 1;
        self.close_remaining == 0
    }
}

pub(crate) struct Activity {
    pub(super) last_activity: Option<time::Instant>,
    pub(super) amplification_received: u64,
    pub(super) amplification_sent: u64,
    pub(super) outer_amplification_received: u64,
    pub(super) outer_amplification_sent: u64,
    pub(super) ack_eliciting_sent_since_last_receive: bool,
    pub(super) peer_address_validated: bool,
}

pub(crate) struct AmpSent {
    inner: u64,
    outer: u64,
    bytes: NonZero<usize>,
}

pub(super) enum AmpError {
    Inner,
    Outer,
}

impl Activity {
    pub(super) fn credit(validated: bool, received: u64, sent: u64) -> u64 {
        if validated {
            return u64::MAX;
        }
        received.saturating_mul(3).saturating_sub(sent)
    }

    pub(super) fn amp_credit(&self) -> u64 {
        Self::credit(
            self.peer_address_validated,
            self.amplification_received,
            self.amplification_sent,
        )
    }

    pub(super) fn outer_credit(&self) -> u64 {
        Self::credit(
            self.peer_address_validated,
            self.outer_amplification_received,
            self.outer_amplification_sent,
        )
    }

    pub(super) fn plan_amp(
        &self,
        bytes: NonZero<usize>,
        overhead: usize,
    ) -> Result<AmpSent, AmpError> {
        let inner = u64::try_from(bytes.get()).map_err(|_| AmpError::Inner)?;
        if inner > self.amp_credit() {
            return Err(AmpError::Inner);
        }
        let bytes = bytes.checked_add(overhead).ok_or(AmpError::Outer)?;
        let outer = u64::try_from(bytes.get()).map_err(|_| AmpError::Outer)?;
        if outer > self.outer_credit() {
            return Err(AmpError::Outer);
        }
        Ok(AmpSent {
            inner: if self.peer_address_validated {
                self.amplification_sent
            } else {
                self.amplification_sent + inner
            },
            outer: if self.peer_address_validated {
                self.outer_amplification_sent
            } else {
                self.outer_amplification_sent + outer
            },
            bytes,
        })
    }

    pub(super) fn commit_amp(&mut self, sent: AmpSent) -> usize {
        self.amplification_sent = sent.inner;
        self.outer_amplification_sent = sent.outer;
        sent.bytes.get()
    }
}

impl Egress {
    pub(super) fn new(setup: Setup) -> Self {
        Self {
            derived: Derived::default(),
            recovery: Recovery {
                spaces: Default::default(),
                rtt: rtt::RttTracker::default(),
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
            activity: Activity {
                last_activity: None,
                amplification_received: 0,
                amplification_sent: 0,
                outer_amplification_received: 0,
                outer_amplification_sent: 0,
                ack_eliciting_sent_since_last_receive: false,
                peer_address_validated: setup.peer_address_validated,
            },
        }
    }
}

const _: () = assert!(std::mem::size_of::<journals::Packet>() == 40);
const _: () = assert!(std::mem::size_of::<AmpSent>() == 3 * std::mem::size_of::<u64>());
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
        let period = try_period(&self.recovery.rtt, &self.recovery.probe, ack, None)?;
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
        let floor = Timing::try_mul(try_pto(&self.recovery.rtt, ack, admitted)?, 3)?;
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
        let (loss, pto_epoch) = self.try_loss(keys, peer.local, now, None, admitted)?;
        let idle = if changed {
            self.try_idle(peer, self.activity.last_activity, admitted)?
        } else {
            self.recovery.timer.idle
        };
        self.recovery.timer = Timer {
            loss,
            pto_epoch,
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
        let (loss, pto_epoch) = self.try_loss(keys, peer.local, now, Some(now), admitted)?;
        let idle = if self.activity.ack_eliciting_sent_since_last_receive {
            self.recovery.timer.idle
        } else {
            self.try_idle(peer, Some(now), admitted)?
        };
        Ok(Timer {
            loss,
            pto_epoch,
            idle,
        })
    }

    pub(in crate::conn) fn try_update(
        &mut self,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
    ) -> Result<(), Timing> {
        let (loss, epoch) = self.try_loss(keys, local, now, None, None)?;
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

    fn try_loss(
        &self,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
        datagram: Option<time::Instant>,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<(Option<time::Instant>, Option<Epoch>), Timing> {
        let life = &self.lifecycle;
        let recovery = &self.recovery;
        let spaces = &recovery.spaces;
        let rtt = &recovery.rtt;
        let probe = &recovery.probe;
        let delay = &recovery.peer_max_ack_delay;
        let journals = &recovery.packet_journals;
        let mut rack: Option<time::Instant> = None;
        for (epoch, space) in Epoch::ALL.into_iter().zip(spaces) {
            let Some(largest) = space.largest_acked else {
                continue;
            };
            if let Some(sent) = journals.loss_sent(epoch, largest) {
                rack = Some(rack.map_or(sent, |previous| previous.min(sent)));
            }
        }
        if let Some(sent) = rack {
            let instant = Timing::try_deadline(sent, rtt.try_delay()?)?;
            return Ok((Some(instant), None));
        }

        let mut pto: Option<(time::Instant, Epoch)> = None;
        let mut periods = [None; 2];
        for (epoch, space) in Epoch::ALL.into_iter().zip(spaces) {
            if epoch == Epoch::Application && !life.handshake_confirmed {
                continue;
            }
            let incoming = (epoch == Epoch::Application).then_some(datagram).flatten();
            if (incoming.is_some() || journals.has_elicit(epoch))
                && let Some(instant) = incoming.or(space.time_of_last_ack_eliciting)
            {
                let with_ack = epoch == Epoch::Application && !delay.is_zero();
                let period = match periods[with_ack as usize] {
                    Some(period) => period,
                    None => {
                        let ack = if with_ack {
                            *delay
                        } else {
                            time::Duration::ZERO
                        };
                        let period = try_period(rtt, probe, ack, admitted)?;
                        periods[with_ack as usize] = Some(period);
                        period
                    }
                };
                let deadline = Timing::try_deadline(instant, period)?;
                if pto.is_none_or(|prior| deadline < prior.0) {
                    pto = Some((deadline, epoch));
                }
            }
        }
        if pto.is_none() && life.sent_initial && !self.is_validated(local) {
            let epoch = if keys.long.handshake().is_some() {
                Epoch::Handshake
            } else if keys.long.initial().is_some() {
                Epoch::Initial
            } else {
                return Ok((None, None));
            };
            let period = try_period(rtt, probe, time::Duration::ZERO, admitted)?;
            pto = Some((Timing::try_deadline(now, period)?, epoch));
        }
        Ok(pto.unzip())
    }
}

fn try_pto(
    rtt: &rtt::RttTracker,
    ack: time::Duration,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<time::Duration, Timing> {
    match admitted {
        Some((delay, pto)) if delay == ack => Ok(pto),
        _ => rtt.try_pto(ack),
    }
}

fn try_period(
    rtt: &rtt::RttTracker,
    probe: &Probe,
    ack: time::Duration,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<time::Duration, Timing> {
    Timing::try_mul(try_pto(rtt, ack, admitted)?, probe.count.backoff())
}
