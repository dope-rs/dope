use std::{iter, num, time};

use o3::depot::capacity;

pub(crate) mod address;
pub(crate) mod local;
pub(crate) mod origin;
pub(crate) mod peer;
pub mod probe;
pub(crate) mod reset;
pub(crate) mod setup;
pub(crate) mod view;

use crate::conn;
use crate::conn::output::{Activity, control};
use crate::proto::path::Peer;
use crate::proto::recovery::{numbers, pmtud};
use crate::wire::packet::{cid, header};
use crate::wire::{frame::decode, varint};

use address::state;
pub(crate) use local::LocalCidKey;

pub(in crate::conn) struct State {
    pub(in crate::conn) peer: peer::Peer,
    pub(in crate::conn) local: local::State,
    pub(in crate::conn) origin: origin::State,
    pub(in crate::conn) gso: Option<num::NonZero<u64>>,
    pub(in crate::conn) address: state::State,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct Key(num::NonZero<u64>);

#[derive(Clone, Copy)]
pub(in crate::conn) struct OutputRoute {
    path: Option<Key>,
}

impl OutputRoute {
    pub(in crate::conn) const ACTIVE: Self = Self { path: None };

    pub(in crate::conn) const fn path(self) -> Option<Key> {
        self.path
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Address {
    Capacity {
        address: Peer,
        reason: capacity::Reason,
    },
    Keys {
        address: Peer,
        next: u64,
    },
    Bytes {
        address: Peer,
        received: u64,
        bytes: usize,
    },
    OuterBytes {
        address: Peer,
        received: u64,
        bytes: usize,
    },
    Deadline {
        now: time::Instant,
        period: time::Duration,
    },
    Cid {
        address: Peer,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum Error {
    Policy { active: Peer, source: Peer },
    Address(Address),
    Peer(capacity::Reason),
    Probe(probe::Error),
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) enum Migration {
    Pending,
    Committed,
}

pub(in crate::conn) enum Admission {
    Validate,
    Respond,
    Preserve,
}

/// A newer non-probing packet selected under the original packet owner.
pub(in crate::conn) struct Intent(header::Number);

impl State {
    pub(in crate::conn) fn new(setup: setup::Setup<'_>) -> Self {
        let setup::Setup {
            identities:
                setup::Identities {
                    local_cid: local,
                    original_dcid: original,
                    peer_cid: peer,
                    peer_first_scid: first,
                },
            tokens,
            peer_shard: shard,
            stateless_reset_secret: reset,
            options,
        } = setup;
        let side = tokens.initiator();
        let limit = options.cid_limit();
        let fixed = options.is_fixed();
        Self {
            peer: peer::Peer::new(peer, shard),
            local: local::State::new(local, reset, limit),
            origin: origin::State::new(original, first, tokens),
            address: state::State::new(side, fixed),
            gso: Some(num::NonZero::<u64>::MIN),
        }
    }

    pub(in crate::conn) const fn ingress(&self) -> view::Ingress<'_> {
        view::Ingress::new(self)
    }

    pub(in crate::conn) fn end(&mut self, control: &control::Pending) {
        let seen = self
            .address
            .ingress
            .and_then(|source| self.address.key_for(source.address));
        self.address.ingress = None;
        if let Some(path) = seen {
            self.sweep(path, control);
        }
    }

    pub(in crate::conn) fn try_admit<const TRACKED: usize>(
        &mut self,
        control: &mut control::Pending,
        now: time::Instant,
        pto: time::Duration,
        mode: Admission,
        response: bool,
    ) -> (Result<Option<Key>, Error>, conn::Effects<TRACKED>) {
        let mut effects = conn::Effects::<TRACKED>::none();
        let result = (|| {
            let Some(source) = self.address.ingress else {
                return Ok(None);
            };
            let active = match self.address.active {
                Some(active) => active,
                None => {
                    self.address.active = Some(source.address);
                    effects.merge(conn::Effects::<TRACKED>::from_bits(conn::Effects::ROUTING));
                    source.address
                }
            };
            if source.address == active {
                return if response {
                    self.address
                        .try_observe(active, 0, 0)
                        .map(Some)
                        .map_err(Error::Address)
                } else {
                    Ok(None)
                };
            }
            if !self.address.allows(active, source.address) {
                return Err(Error::Policy {
                    active,
                    source: source.address,
                });
            }
            if matches!(mode, Admission::Preserve) {
                return Ok(None);
            }
            let pending = self
                .address
                .candidate
                .and_then(|item| self.address.get(item.path()))
                .is_some_and(|path| path.address == source.address)
                && self.address.candidate.is_some_and(|item| {
                    !item.is_stopped() || control.probe.has_response(item.path())
                });
            if matches!(mode, Admission::Respond) {
                let previous = self
                    .address
                    .previous
                    .and_then(|item| self.address.get(item.path()))
                    .is_some_and(|path| path.address == source.address);
                if !pending && !previous {
                    return Err(Error::Address(Address::Cid {
                        address: source.address,
                    }));
                }
            }
            if pending || matches!(mode, Admission::Respond) {
                let path = self
                    .address
                    .try_observe(source.address, source.bytes, source.outer_bytes)
                    .map_err(Error::Address)?;
                effects.merge(conn::Effects::<TRACKED>::from_bits(conn::Effects::TRANSMIT));
                return Ok(Some(path));
            }
            let Some(data) = source.challenge else {
                return if response {
                    Err(Error::Address(Address::Cid {
                        address: source.address,
                    }))
                } else {
                    Ok(None)
                };
            };
            let deadline = now
                .checked_add(pto)
                .ok_or(Error::Address(Address::Deadline { now, period: pto }))?;
            let old = self.address.candidate;
            if old.is_some_and(|item| control.probe.has_response(item.path())) {
                return Err(Error::Address(Address::Cid {
                    address: source.address,
                }));
            }
            if let Some(previous) = self.address.previous {
                if control.probe.has_response(previous.path())
                    && self
                        .address
                        .get(previous.path())
                        .is_some_and(|path| path.address != active)
                {
                    return Err(Error::Address(Address::Cid {
                        address: source.address,
                    }));
                }
                self.expire_old(previous.path(), control)
                    .map_err(Error::Peer)?;
                effects.merge(conn::Effects::<TRACKED>::from_bits(conn::Effects::TRANSMIT));
            }
            if let Some(old) = old {
                self.peer.try_abandon(control).map_err(Error::Peer)?;
                control.abandon(old.path());
                self.address.candidate = None;
                self.sweep(old.path(), control);
                effects.merge(conn::Effects::<TRACKED>::from_bits(conn::Effects::TRANSMIT));
            }
            let path = self
                .address
                .try_observe(source.address, source.bytes, source.outer_bytes)
                .map_err(Error::Address)?;
            let previous = match self.address.try_observe(active, 0, 0) {
                Ok(previous) => previous,
                Err(error) => {
                    self.sweep(path, control);
                    return Err(Error::Address(error));
                }
            };
            if let Err(error) = control.probe.try_pair(data, [path, previous]) {
                self.sweep(path, control);
                self.sweep(previous, control);
                return Err(Error::Probe(error));
            }
            self.peer.spare.reserve(false);
            self.address.candidate = Some(state::Candidate::new(path, deadline));
            self.address.previous = Some(state::Candidate::new(previous, deadline));
            effects.merge(conn::Effects::<TRACKED>::from_bits(conn::Effects::TRANSMIT));
            Ok(Some(path))
        })();
        (result, effects)
    }

    pub(in crate::conn) fn try_service<const TRACKED: usize>(
        &mut self,
        now: time::Instant,
        pto: time::Duration,
        token: Option<[u8; 8]>,
        control: &mut control::Pending,
    ) -> Result<conn::Effects<TRACKED>, capacity::Reason> {
        let Some((kind, item)) = self.address.validation() else {
            return Ok(conn::Effects::<TRACKED>::none());
        };
        let Some(deadline) = item.deadline() else {
            return Ok(conn::Effects::<TRACKED>::none());
        };
        if now < deadline {
            return Ok(conn::Effects::<TRACKED>::none());
        }
        if item.is_expired(now, pto) {
            return self.try_expire(kind, item.path(), control);
        }
        let Some(data) = token else {
            return self.try_expire(kind, item.path(), control);
        };
        let item = match kind {
            state::Validation::Candidate => self.address.candidate.as_mut(),
            state::Validation::Previous => self.address.previous.as_mut(),
        };
        let Some(item) = item else {
            return Ok(conn::Effects::<TRACKED>::none());
        };
        let path = item.path();
        match control.probe.try_probe(data, Some(path)) {
            Ok(()) => {
                if item.retry(pto).is_some() {
                    Ok(conn::Effects::<TRACKED>::from_bits(conn::Effects::TRANSMIT))
                } else {
                    self.try_expire(kind, path, control)
                }
            }
            Err(_) => self.try_expire(kind, path, control),
        }
    }

    fn try_expire<const TRACKED: usize>(
        &mut self,
        kind: state::Validation,
        path: Key,
        control: &mut control::Pending,
    ) -> Result<conn::Effects<TRACKED>, capacity::Reason> {
        match kind {
            state::Validation::Candidate => {
                control.abandon(path);
                if control.probe.has_response(path) {
                    if let Some(item) = self.address.candidate.as_mut() {
                        item.stop();
                    }
                } else {
                    self.peer.try_abandon(control)?;
                    self.address.candidate = None;
                    self.sweep(path, control);
                }
            }
            state::Validation::Previous => self.expire_old(path, control)?,
        }
        Ok(conn::Effects::<TRACKED>::from_bits(conn::Effects::TRANSMIT))
    }

    fn expire_old(
        &mut self,
        path: Key,
        control: &mut control::Pending,
    ) -> Result<(), capacity::Reason> {
        if self.address.candidate.is_some() || control.probe.has_response(path) {
            control.abandon(path);
            if let Some(item) = self.address.previous.as_mut() {
                item.stop();
            }
            return Ok(());
        }
        self.peer.release_old(control)?;
        control.abandon(path);
        self.address.previous = None;
        self.sweep(path, control);
        Ok(())
    }

    pub(in crate::conn) fn transmit<const TRACKED: usize>(
        &mut self,
        path: Option<Key>,
        bytes: usize,
        outer: usize,
        control: &control::Pending,
    ) -> conn::Effects<TRACKED> {
        'record: {
            let Some(path) = path else {
                self.peer.use_active();
                break 'record;
            };
            let active = self.address.active;
            let Some(item) = self.address.get_mut(path) else {
                break 'record;
            };
            if Some(item.address) == active {
                self.peer.use_active();
            } else {
                self.peer.use_selected();
                let Some(sent) = item.sent.checked_add(bytes as u64) else {
                    break 'record;
                };
                let Some(outer) = item.outer_sent.checked_add(outer as u64) else {
                    break 'record;
                };
                item.sent = sent;
                item.outer_sent = outer;
            }
            self.sweep(path, control);
        }
        if self.peer.is_dirty() {
            conn::Effects::<TRACKED>::from_bits(conn::Effects::ROUTING)
        } else {
            conn::Effects::<TRACKED>::none()
        }
    }

    pub(in crate::conn) fn try_respond(
        &mut self,
        token: [u8; 8],
        now: time::Instant,
        control: &mut control::Pending,
    ) -> Result<probe::Completion, capacity::Reason> {
        let result = control.validate(token);
        let probe::Completion::Accepted {
            path: Some(key),
            expanded,
        } = result
        else {
            return Ok(result);
        };
        if let Some(item) = self
            .address
            .candidate
            .as_mut()
            .filter(|item| item.path() == key)
        {
            if expanded {
                item.validate();
            } else {
                item.expand(now);
            }
            control.abandon(key);
        }
        if let Some(path) = self.address.get_mut(key) {
            path.validated = true;
        }
        if self.address.previous.is_some_and(|item| item.path() == key) {
            self.expire_old(key, control)?;
        }
        Ok(result)
    }

    /// Reachability and the latest migration intent may arrive in either order.
    pub(in crate::conn) fn try_migrate(
        &mut self,
        control: &mut control::Pending,
    ) -> Result<Migration, capacity::Reason> {
        let Some((path, address)) = self.candidate() else {
            return Ok(Migration::Pending);
        };
        if self
            .peer
            .try_activate(control, self.address.previous.is_some())?
            == Migration::Pending
        {
            return Ok(Migration::Pending);
        }
        self.migrate(path, address, control);
        Ok(Migration::Committed)
    }

    fn candidate(&self) -> Option<(Key, Peer)> {
        let item = self.address.candidate.filter(|item| item.is_complete())?;
        let address = self.address.get(item.path())?.address;
        Some((item.path(), address))
    }

    fn migrate(&mut self, path: Key, address: Peer, control: &mut control::Pending) {
        control.abandon(path);
        self.address.active = Some(address);
        self.gso = Some(control.probe.next_key());
        self.address.candidate = None;
        self.sweep(path, control);
    }

    fn sweep(&mut self, path: Key, control: &control::Pending) {
        if self
            .address
            .candidate
            .is_some_and(|item| item.path() == path)
            || self
                .address
                .previous
                .is_some_and(|item| item.path() == path)
            || control.probe.has_path(path)
        {
            return;
        }
        self.address.remove(path);
    }

    pub(in crate::conn) fn set_peer(&mut self, id: cid::Id) -> Result<(), conn::Error> {
        self.peer.set_id(id)?;
        self.origin.peer_first_scid = Some(id);
        Ok(())
    }

    pub(in crate::conn) fn accept(
        &mut self,
        update: decode::Notice<cid::Id>,
        retire: decode::Retire,
        control: &mut control::Pending,
    ) -> Result<Migration, peer::Error> {
        let previous = self
            .address
            .previous
            .and_then(|item| self.address.get(item.path()))
            .map(|route| {
                (
                    route.address,
                    *self.peer.previous().unwrap_or_else(|| self.peer.id()),
                )
            });
        let pending = self.candidate();
        let peer = &mut self.peer;
        let (sequence, prior) = retire.into_parts();
        let (id, token) = update.into_parts();
        if peer.active.id.is_empty() {
            return Err(peer::Error::Connection(conn::Error::ProtocolViolation));
        }
        peer.validate_id(id.as_ref_id())
            .map_err(peer::Error::Connection)?;
        let token = reset::Token::new(token);
        let known = if peer.active.sequence == sequence {
            Some(&peer.active)
        } else {
            peer.spare.iter().find(|cid| cid.sequence == sequence)
        };
        if let Some(existing) = known
            && !existing.matches(id, token)
        {
            return Err(peer::Error::Connection(conn::Error::ProtocolViolation));
        }
        let known = known.is_some();
        let prior = peer.retire_prior_to.max(prior);

        let retained = usize::from(peer.active.sequence >= prior)
            + peer
                .spare
                .iter()
                .filter(|cid| cid.sequence >= prior)
                .count();
        let admit = !known && sequence.get() > control.probe.retired() && sequence >= prior;
        let obsolete = (!known && !admit).then_some((sequence, false));
        let total = retained + usize::from(admit);
        if total == 0 || total as u64 > self.local.active_connection_id_limit {
            return Err(peer::Error::Connection(conn::Error::ConnectionIdLimit));
        }

        let incoming = admit.then_some(peer::Cid {
            sequence,
            id,
            reset_token: Some(token),
            used: false,
        });
        let changed = peer.active.sequence < prior;
        let occupied = match peer.spare.selected() {
            peer::Selection::Candidate(cid) | peer::Selection::Previous(cid) if cid.used => {
                Some(cid.sequence)
            }
            peer::Selection::Idle
            | peer::Selection::Candidate(_)
            | peer::Selection::Previous(_) => None,
        };
        let promoted = match (peer.spare.selected(), pending) {
            (peer::Selection::Candidate(cid), Some(pending))
                if changed && cid.sequence >= prior =>
            {
                Some((*cid, pending))
            }
            _ => None,
        };
        let next = if changed {
            Some(
                match &promoted {
                    Some((cid, _)) => Some(*cid),
                    None => None,
                }
                .or_else(|| {
                    peer.spare
                        .iter()
                        .filter(|cid| cid.sequence >= prior && Some(cid.sequence) != occupied)
                        .copied()
                        .chain(incoming)
                        .min_by_key(|cid| cid.sequence)
                })
                .ok_or(peer::Error::Connection(
                    conn::Error::ConnectionIdUnavailable,
                ))?,
            )
        } else {
            None
        };
        if prior > peer.retire_prior_to || obsolete.is_some() {
            control
                .probe
                .try_retire(
                    varint::VarInt::saturate(u128::from(prior.get().saturating_sub(1))),
                    iter::once((peer.active.sequence, peer.active.sequence >= prior))
                        .chain(
                            peer.spare
                                .iter()
                                .map(|cid| (cid.sequence, cid.sequence >= prior)),
                        )
                        .chain(obsolete),
                )
                .map_err(|reason| match reason {
                    capacity::Reason::Full => {
                        peer::Error::Connection(conn::Error::ConnectionIdLimit)
                    }
                    capacity::Reason::Allocation(_) => peer::Error::Capacity(reason),
                })?;
        }
        peer.retire_prior_to = prior;
        peer.spare
            .update(prior, next, incoming, &mut peer.reset_tokens_dirty);
        if let Some(next) = next {
            peer.active = next;
        }
        peer.reset_tokens_dirty |= changed;
        let result = match promoted {
            Some((_, (path, address))) => {
                self.migrate(path, address, control);
                Migration::Committed
            }
            None => Migration::Pending,
        };
        let previous = previous
            .filter(|(address, _)| Some(*address) != self.address.active)
            .map(|(_, cid)| cid);
        if let Some(previous) = previous
            && self.peer.previous().unwrap_or_else(|| self.peer.id()) != &previous
        {
            if let Some(path) = self.address.previous.as_mut() {
                path.stop();
                let key = path.path();
                control.abandon(key);
                if !control.probe.has_response(key) {
                    self.address.previous = None;
                    self.sweep(key, control);
                }
            }
        }
        if self.address.candidate.is_some() {
            self.peer.spare.reserve(false);
        } else if previous.is_some() && self.address.previous.is_some() {
            self.peer.spare.reserve(true);
        }
        Ok(result)
    }
    pub(in crate::conn) fn output_route(
        &self,
        control: &control::Pending,
        ceiling: usize,
        packet: &numbers::Packet,
    ) -> (OutputRoute, &cid::Id, usize, Option<&Peer>) {
        for path in control.paths() {
            let Some(observed) = self.address.get(path) else {
                continue;
            };
            let cid = if self.address.active.as_ref() == Some(&observed.address) {
                Some(self.peer.id())
            } else if self
                .address
                .candidate
                .is_some_and(|item| item.path() == path)
            {
                self.peer.spare()
            } else if self
                .address
                .previous
                .is_some_and(|item| item.path() == path)
            {
                self.peer.previous()
            } else {
                None
            };
            let Some(cid) = cid else {
                continue;
            };
            let mut limit = ceiling.min(usize::from(observed.address.max_payload().get()));
            let mut expanded = observed.validated;
            if !observed.validated {
                let inner = Activity::credit(false, observed.received, observed.sent);
                let outer = Activity::credit(false, observed.outer_received, observed.outer_sent)
                    .saturating_sub(observed.address.overhead() as u64);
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
            if limit >= minimum {
                return (
                    OutputRoute { path: Some(path) },
                    cid,
                    limit,
                    Some(&observed.address),
                );
            }
        }
        (
            OutputRoute::ACTIVE,
            self.peer.id(),
            ceiling.min(usize::from(self.address.max_payload().get())),
            None,
        )
    }
}

const _: () = {
    assert!(std::mem::size_of::<LocalCidKey>() == 8);
    assert!(std::mem::size_of::<Key>() == 8);
    assert!(std::mem::size_of::<OutputRoute>() == 8);
};
