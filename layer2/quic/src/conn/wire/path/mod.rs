use crate::conn::output::control;
use std::{num, time};

use o3::depot::capacity;

pub(crate) mod address;
pub mod local;
pub(crate) mod origin;
pub(crate) mod peer;
pub mod probe;
pub(crate) mod reset;
pub(crate) mod setup;
pub(crate) mod view;

use crate::conn;
use crate::proto::path::Peer;
use crate::proto::recovery::numbers;
use crate::wire::frame::decode;
use crate::wire::packet::{cid, header};

use address::state;

pub struct State {
    pub(in crate::conn) peer: peer::Peer,
    pub local: local::State,
    pub(in crate::conn) origin: origin::State,
    pub gso: Option<num::NonZero<u64>>,
    pub address: state::State,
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

    pub const fn ingress(&self) -> view::Ingress<'_> {
        view::Ingress::new(self)
    }

    pub(in crate::conn) fn end(&mut self, control: &control::State) {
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
        control: &mut control::State,
        now: time::Instant,
        pto: time::Duration,
        mode: Admission,
        response: bool,
        effects: &mut conn::Effects<TRACKED>,
    ) -> Result<Option<Key>, Error> {
        let Some(source) = self.address.ingress else {
            return Ok(None);
        };
        source.try_admit(self, control, now, pto, mode, response, effects)
    }

    pub(in crate::conn) fn try_service<const TRACKED: usize>(
        &mut self,
        now: time::Instant,
        pto: time::Duration,
        token: Option<[u8; 8]>,
        control: &mut control::State,
    ) -> Result<conn::Effects<TRACKED>, capacity::Reason> {
        let Some((kind, item)) = self.address.validation() else {
            return Ok(conn::Effects::none());
        };
        if now < item.deadline {
            return Ok(conn::Effects::none());
        }
        let path = item.path();
        if !item.is_expired(now, pto)
            && let Some(data) = token
            && control.probe.try_probe(data, Some(path)).is_ok()
            && let Some(item) = (match kind {
                state::Validation::Candidate => self.address.candidate.as_mut(),
                state::Validation::Previous => self.address.previous.as_mut(),
            })
            && item.retry(pto).is_some()
        {
            return Ok(conn::Effects::from_bits(conn::Effects::TRANSMIT));
        }
        self.try_expire(kind, path, control)
    }

    fn try_expire<const TRACKED: usize>(
        &mut self,
        kind: state::Validation,
        path: Key,
        control: &mut control::State,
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
        control: &mut control::State,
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
        control: &control::State,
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
        control: &mut control::State,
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
        control: &mut control::State,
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

    fn migrate(&mut self, path: Key, address: Peer, control: &mut control::State) {
        control.abandon(path);
        self.address.active = Some(address);
        self.gso = Some(control.probe.next_key());
        self.address.candidate = None;
        self.sweep(path, control);
    }

    fn sweep(&mut self, path: Key, control: &control::State) {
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
        control: &mut control::State,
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
        let result = self.peer.accept(
            update,
            retire,
            self.local.active_connection_id_limit,
            pending.is_some(),
            control,
        )?;
        if let (Migration::Committed, Some((path, address))) = (result, pending) {
            self.migrate(path, address, control);
        }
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
        control: &control::State,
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
            if let Some(limit) = observed.packet_limit(ceiling, cid, packet) {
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
    assert!(std::mem::size_of::<local::Key>() == 8);
    assert!(std::mem::size_of::<Key>() == 8);
    assert!(std::mem::size_of::<OutputRoute>() == 8);
};
