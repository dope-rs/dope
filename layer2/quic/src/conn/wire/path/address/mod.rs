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

impl Ingress {
    pub(super) fn try_admit<const TRACKED: usize>(
        self,
        paths: &mut path::State,
        control: &mut control::State,
        now: time::Instant,
        pto: time::Duration,
        mode: Admission,
        response: bool,
        effects: &mut conn::Effects<TRACKED>,
    ) -> Result<Option<Key>, Error> {
        let active = match paths.address.active {
            Some(active) => active,
            None => {
                paths.address.active = Some(self.address);
                effects.insert(conn::Effects::ROUTING);
                self.address
            }
        };
        if self.address == active {
            return if response {
                paths
                    .address
                    .try_observe(active, 0, 0)
                    .map(Some)
                    .map_err(Error::Address)
            } else {
                Ok(None)
            };
        }
        if !paths.address.allows(active, self.address) {
            return Err(Error::Policy {
                active,
                source: self.address,
            });
        }
        if matches!(mode, Admission::Preserve) {
            return Ok(None);
        }
        let pending = paths.address.candidate.is_some_and(|item| {
            paths
                .address
                .get(item.path())
                .is_some_and(|path| path.address == self.address)
                && (!item.is_stopped() || control.probe.has_response(item.path()))
        });
        if matches!(mode, Admission::Respond) {
            let previous = paths
                .address
                .previous
                .and_then(|item| paths.address.get(item.path()))
                .is_some_and(|path| path.address == self.address);
            if !pending && !previous {
                return Err(Error::Address(Address::Cid {
                    address: self.address,
                }));
            }
        }
        if pending || matches!(mode, Admission::Respond) {
            let path = paths
                .address
                .try_observe(self.address, self.bytes, self.outer_bytes)
                .map_err(Error::Address)?;
            effects.insert(conn::Effects::TRANSMIT);
            return Ok(Some(path));
        }
        let Some(data) = self.challenge else {
            return if response {
                Err(Error::Address(Address::Cid {
                    address: self.address,
                }))
            } else {
                Ok(None)
            };
        };
        let deadline = now
            .checked_add(pto)
            .ok_or(Error::Address(Address::Deadline { now, period: pto }))?;
        let old = paths.address.candidate;
        if old.is_some_and(|item| control.probe.has_response(item.path())) {
            return Err(Error::Address(Address::Cid {
                address: self.address,
            }));
        }
        if let Some(previous) = paths.address.previous {
            if control.probe.has_response(previous.path())
                && paths
                    .address
                    .get(previous.path())
                    .is_some_and(|path| path.address != active)
            {
                return Err(Error::Address(Address::Cid {
                    address: self.address,
                }));
            }
            paths
                .expire_old(previous.path(), control)
                .map_err(Error::Peer)?;
            effects.insert(conn::Effects::TRANSMIT);
        }
        if let Some(old) = old {
            paths.peer.try_abandon(control).map_err(Error::Peer)?;
            control.abandon(old.path());
            paths.address.candidate = None;
            paths.sweep(old.path(), control);
            effects.insert(conn::Effects::TRANSMIT);
        }
        let path = paths
            .address
            .try_observe(self.address, self.bytes, self.outer_bytes)
            .map_err(Error::Address)?;
        let previous = match paths.address.try_observe(active, 0, 0) {
            Ok(previous) => previous,
            Err(error) => {
                paths.sweep(path, control);
                return Err(Error::Address(error));
            }
        };
        if let Err(error) = control.probe.try_pair(data, [path, previous]) {
            paths.sweep(path, control);
            paths.sweep(previous, control);
            return Err(Error::Probe(error));
        }
        paths.peer.spare.reserve(false);
        paths.address.candidate = Some(state::Candidate::new(path, deadline));
        paths.address.previous = Some(state::Candidate::new(previous, deadline));
        effects.insert(conn::Effects::TRANSMIT);
        Ok(Some(path))
    }
}
