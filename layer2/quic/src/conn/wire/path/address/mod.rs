pub(super) mod policy;
pub(in crate::conn) mod state;

use crate::{
    conn::{self, output::control, wire::path},
    proto::path::Peer,
};
use path::{Address, Admission, Error, Key};
use std::time;

#[derive(Clone, Copy)]
pub(in crate::conn::wire::path) struct Ingress {
    pub(in crate::conn::wire::path) address: Peer,
    pub(in crate::conn::wire::path) bytes: usize,
    pub(in crate::conn::wire::path) outer_bytes: usize,
    pub(in crate::conn::wire::path) challenge: Option<[[u8; 8]; 2]>,
}

impl path::State {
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
        let active = match self.address.active {
            Some(active) => active,
            None => {
                self.address.active = Some(source.address);
                effects.insert(conn::Effects::ROUTING);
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
            return Err(Error::Policy { active });
        }
        if matches!(mode, Admission::Preserve) {
            return Ok(None);
        }
        let pending = self.address.candidate.is_some_and(|item| {
            self.address
                .get(item.path())
                .is_some_and(|path| path.address == source.address)
                && (!item.is_stopped() || control.probe.has_response(item.path()))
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
            effects.insert(conn::Effects::TRANSMIT);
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
            effects.insert(conn::Effects::TRANSMIT);
        }
        if let Some(old) = old {
            self.peer.try_abandon(control).map_err(Error::Peer)?;
            control.abandon(old.path());
            self.address.candidate = None;
            self.sweep(old.path(), control);
            effects.insert(conn::Effects::TRANSMIT);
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
        effects.insert(conn::Effects::TRANSMIT);
        Ok(Some(path))
    }
}
