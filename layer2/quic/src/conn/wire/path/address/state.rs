use crate::{
    conn::{self, output::Activity, wire::packet::Destination as _},
    proto::recovery::{numbers, pmtud},
    wire::packet::cid,
};
use std::{mem, num, ops::Deref, time};

use o3::depot::{array::copy, capacity};

use crate::conn::wire::path;
use crate::conn::wire::path::address;
use crate::proto::path::Peer;
use crate::wire::packet::header;
use crate::wire::stream::Initiator;

use address::policy;
use path::Address;

#[derive(Clone, Copy)]
pub(in crate::conn::wire::path) struct Candidate {
    path: path::Key,
    pub(in crate::conn::wire::path) deadline: time::Instant,
    attempt: Attempt,
    proof: Proof,
}

#[derive(Clone, Copy)]
enum Attempt {
    Expanded,
    First,
    Second,
    Last,
    Stopped,
}

#[derive(Clone, Copy)]
enum Proof {
    None,
    Reachable,
    NonProbing,
    Complete,
}

impl Attempt {
    const fn left(self) -> u32 {
        match self {
            Self::Expanded => 3,
            Self::First => 2,
            Self::Second => 1,
            Self::Last | Self::Stopped => 0,
        }
    }

    fn advance(self) -> Option<Self> {
        match self {
            Self::Expanded => Some(Self::First),
            Self::First => Some(Self::Second),
            Self::Second => Some(Self::Last),
            Self::Last | Self::Stopped => None,
        }
    }
}

impl Proof {
    const fn is_validated(self) -> bool {
        matches!(self, Self::Reachable | Self::Complete)
    }

    const fn is_complete(self) -> bool {
        matches!(self, Self::Complete)
    }

    const fn validate(self) -> Self {
        match self {
            Self::None | Self::Reachable => Self::Reachable,
            Self::NonProbing | Self::Complete => Self::Complete,
        }
    }

    const fn observe(self, active: bool) -> Self {
        match (self.is_validated(), active) {
            (false, false) => Self::None,
            (false, true) => Self::NonProbing,
            (true, false) => Self::Reachable,
            (true, true) => Self::Complete,
        }
    }
}

impl Candidate {
    pub(in crate::conn::wire::path) fn new(path: path::Key, deadline: time::Instant) -> Self {
        Self {
            path,
            deadline,
            attempt: Attempt::First,
            proof: Proof::None,
        }
    }

    pub(in crate::conn::wire::path) const fn path(self) -> path::Key {
        self.path
    }

    pub(in crate::conn::wire::path) fn is_expired(
        self,
        now: time::Instant,
        pto: time::Duration,
    ) -> bool {
        let Some(expiry) = pto
            .checked_mul(self.attempt.left())
            .and_then(|delay| self.deadline.checked_add(delay))
        else {
            return false;
        };
        now >= expiry
    }

    pub(in crate::conn::wire::path) fn retry(&mut self, pto: time::Duration) -> Option<Retried> {
        let attempt = self.attempt.advance()?;
        let deadline = self.deadline.checked_add(pto)?;
        self.deadline = deadline;
        self.attempt = attempt;
        Some(Retried)
    }

    pub(in crate::conn::wire::path) const fn validate(&mut self) {
        self.proof = self.proof.validate();
    }

    pub(in crate::conn::wire::path) fn expand(&mut self, now: time::Instant) {
        self.deadline = now;
        self.attempt = Attempt::Expanded;
    }

    pub(in crate::conn::wire::path) const fn observe(&mut self, active: bool) {
        self.proof = self.proof.observe(active);
    }

    pub(in crate::conn::wire::path) const fn is_complete(self) -> bool {
        self.proof.is_complete()
    }

    pub(in crate::conn::wire::path) const fn can_recover(self) -> bool {
        matches!(self.proof, Proof::NonProbing) && !self.is_stopped()
    }

    pub(in crate::conn::wire::path) const fn is_stopped(self) -> bool {
        matches!(self.attempt, Attempt::Stopped)
    }

    pub(in crate::conn::wire::path) fn stop(&mut self) {
        self.attempt = Attempt::Stopped;
    }
}

pub(in crate::conn::wire::path) struct Retried;

#[derive(Clone, Copy)]
pub(in crate::conn::wire::path) enum Validation {
    Candidate,
    Previous,
}

impl Validation {
    pub(in crate::conn::wire::path) fn next<T: Deref<Target = Candidate>>(
        current: Option<T>,
        previous: Option<T>,
    ) -> Option<(Self, T)> {
        let pending = |item: &T| !item.proof.is_validated() && !item.is_stopped();
        match (current.filter(pending), previous.filter(pending)) {
            (Some(next), Some(old)) if old.deadline < next.deadline => Some((Self::Previous, old)),
            (Some(next), _) => Some((Self::Candidate, next)),
            (None, old) => old.map(|item| (Self::Previous, item)),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn::wire::path) struct Observed {
    pub(in crate::conn::wire::path) key: path::Key,
    pub(in crate::conn::wire::path) address: Peer,
    pub(in crate::conn::wire::path) received: u64,
    pub(in crate::conn::wire::path) sent: u64,
    pub(in crate::conn::wire::path) outer_received: u64,
    pub(in crate::conn::wire::path) outer_sent: u64,
    pub(in crate::conn::wire::path) validated: bool,
}

impl Observed {
    pub(in crate::conn::wire::path) fn packet_limit(
        &self,
        ceiling: usize,
        cid: &cid::Id,
        packet: &numbers::Packet,
    ) -> Option<usize> {
        let mut limit = ceiling.min(usize::from(self.address.max_payload().get()));
        let mut expanded = self.validated;
        if !self.validated {
            let inner = Activity::credit(false, self.received, self.sent);
            let outer = Activity::credit(false, self.outer_received, self.outer_sent)
                .saturating_sub(self.address.overhead() as u64);
            let room = inner.min(outer).min(usize::MAX as u64) as usize;
            expanded = room >= pmtud::BASE_PMTU as usize;
            limit = limit.min(room);
        }
        let minimum = 1usize
            .saturating_add(cid.len())
            .saturating_add(usize::from(packet.encoded_len()))
            .saturating_add(9)
            .saturating_add(conn::TAG_LEN);
        let minimum = if expanded {
            minimum.max(pmtud::BASE_PMTU as usize)
        } else {
            minimum
        };
        (limit >= minimum).then_some(limit)
    }
}

pub struct State {
    pub(in crate::conn::wire::path) active: Option<Peer>,
    pub(in crate::conn::wire::path) ingress: Option<address::Ingress>,
    pub(in crate::conn::wire::path) candidate: Option<Candidate>,
    pub(in crate::conn::wire::path) previous: Option<Candidate>,
    pub(in crate::conn::wire::path) highest_non_probing: Option<header::Number>,
    pub(in crate::conn::wire::path) observed: copy::Vec<Observed, 2>,
    next_path_key: num::NonZero<u64>,
    policy: policy::Policy,
}

impl State {
    pub(in crate::conn::wire::path) fn new(local: Initiator, fixed: bool) -> Self {
        Self {
            active: None,
            ingress: None,
            candidate: None,
            previous: None,
            highest_non_probing: None,
            observed: copy::Vec::new(),
            next_path_key: num::NonZero::<u64>::MIN,
            policy: policy::Policy::new(local, fixed),
        }
    }

    pub(in crate::conn::wire::path) fn allows(&self, active: Peer, source: Peer) -> bool {
        self.policy.allows(active, source)
    }

    fn validation(&self) -> Option<&Candidate> {
        Validation::next(self.candidate.as_ref(), self.previous.as_ref()).map(|entry| entry.1)
    }

    pub(in crate::conn::wire::path) fn key_for(&self, address: Peer) -> Option<path::Key> {
        self.observed
            .iter()
            .find(|path| path.address == address)
            .map(|path| path.key)
    }

    pub(in crate::conn::wire::path) fn get(&self, key: path::Key) -> Option<&Observed> {
        self.observed.iter().find(|path| path.key == key)
    }

    pub(in crate::conn::wire::path) fn get_mut(&mut self, key: path::Key) -> Option<&mut Observed> {
        self.observed.iter_mut().find(|path| path.key == key)
    }

    pub(in crate::conn::wire::path) fn try_observe(
        &mut self,
        address: Peer,
        bytes: usize,
        outer: usize,
    ) -> Result<path::Key, Address> {
        if let Some(path) = self
            .observed
            .iter_mut()
            .find(|path| path.address == address)
        {
            let Some(received) = path.received.checked_add(bytes as u64) else {
                return Err(Address::Bytes {
                    address,
                    received: path.received,
                    bytes,
                });
            };
            let Some(total) = path.outer_received.checked_add(outer as u64) else {
                return Err(Address::OuterBytes {
                    address,
                    received: path.outer_received,
                    bytes: outer,
                });
            };
            path.received = received;
            path.outer_received = total;
            return Ok(path.key);
        }
        let vacant = self.observed.vacancy().ok_or(Address::Capacity {
            address,
            reason: capacity::Reason::Full,
        })?;
        let next = self.next_path_key;
        let Some(after) = next.checked_add(1) else {
            return Err(Address::Keys {
                address,
                next: next.get(),
            });
        };
        let key = path::Key(next);
        self.next_path_key = after;
        vacant.insert(Observed {
            key,
            address,
            received: bytes as u64,
            sent: 0,
            outer_received: outer as u64,
            outer_sent: 0,
            validated: Some(address) == self.active,
        });
        Ok(key)
    }

    pub(in crate::conn::wire::path) fn remove(&mut self, key: path::Key) {
        let mut sift = self.observed.sift();
        while let Some(row) = sift.row() {
            if row.get().key != key {
                row.keep();
            }
        }
    }

    pub(in crate::conn) fn bind(&mut self, address: Peer) -> Peer {
        *self.active.get_or_insert(address)
    }

    pub(in crate::conn) fn begin(
        &mut self,
        address: Peer,
        bytes: usize,
        outer: usize,
        token: Option<[[u8; 8]; 2]>,
    ) {
        self.ingress = Some(address::Ingress {
            address,
            bytes,
            outer_bytes: outer,
            challenge: token,
        });
    }

    /// Only the newest authenticated non-probing 1-RTT packet carries intent.
    pub(in crate::conn) fn intent(&self, number: header::Number) -> Option<path::Intent> {
        if self
            .highest_non_probing
            .is_some_and(|prior| number <= prior)
        {
            return None;
        }
        Some(path::Intent(number))
    }

    pub(in crate::conn) fn observe(&mut self, intent: path::Intent) {
        self.highest_non_probing = Some(intent.0);
        let ingress = match self.ingress {
            Some(source) if Some(source.address) != self.active => self.key_for(source.address),
            _ => None,
        };
        if let Some(item) = self.candidate.as_mut() {
            item.observe(ingress == Some(item.path()));
        }
    }

    pub(in crate::conn) fn deadline(&self) -> Option<time::Instant> {
        self.validation().map(|item| item.deadline)
    }

    pub fn overhead(&self) -> usize {
        self.active
            .iter()
            .chain(self.observed.iter().map(|path| &path.address))
            .map(Peer::overhead)
            .max()
            .unwrap_or(0)
    }

    pub(in crate::conn) fn max_payload(&self) -> num::NonZero<u16> {
        self.active
            .as_ref()
            .map_or(num::NonZero::<u16>::MAX, |peer| peer.max_payload())
    }
}

const _: () = {
    assert!(mem::size_of::<Attempt>() == 1);
    assert!(mem::size_of::<Proof>() == 1);
    assert!(mem::size_of::<Candidate>() == 32);
    assert!(!mem::needs_drop::<Candidate>());
    assert!(
        mem::size_of::<copy::Vec<Observed, 2>>()
            == 2 * mem::size_of::<Observed>() + mem::size_of::<u64>()
    );
};
