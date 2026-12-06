pub(super) mod policy;
pub(in crate::conn) mod state;

use crate::{
    conn::{self, output::control, wire::path},
    proto::path::Peer,
};
use path::{Address, Error, Key};
use std::time;

#[derive(Clone, Copy)]
pub(in crate::conn::wire::path) struct Ingress {
    pub(in crate::conn::wire::path) address: Peer,
    pub(in crate::conn::wire::path) bytes: usize,
    pub(in crate::conn::wire::path) outer_bytes: usize,
    pub(in crate::conn::wire::path) challenge: Option<[[u8; 8]; 2]>,
}

pub(in crate::conn) enum Admission {
    Validate { reply: bool },
    Respond,
    Preserve,
}

impl Admission {
    pub(in crate::conn) fn try_apply<const TRACKED: usize>(
        self,
        path: &mut path::State,
        control: &mut control::State,
        now: time::Instant,
        pto: time::Duration,
        effects: &mut conn::Effects<TRACKED>,
    ) -> Result<Option<Key>, Error> {
        let Some(source) = path.address.ingress else {
            return Ok(None);
        };
        let reply = matches!(self, Self::Respond | Self::Validate { reply: true });
        let active = match path.address.active {
            Some(active) => active,
            None => {
                path.address.active = Some(source.address);
                effects.insert(conn::Effects::ROUTING);
                source.address
            }
        };
        if source.address == active {
            return if reply {
                path.address
                    .try_observe(active, 0, 0)
                    .map(Some)
                    .map_err(Error::Address)
            } else {
                Ok(None)
            };
        }
        if !path.address.allows(active, source.address) {
            return Err(Error::Policy { active });
        }
        if matches!(self, Self::Preserve) {
            return Ok(None);
        }
        let pending = path.address.candidate.is_some_and(|item| {
            path.address
                .get(item.path())
                .is_some_and(|path| path.address == source.address)
                && (!item.is_stopped() || control.probe.has_response(item.path()))
        });
        if pending || matches!(self, Self::Respond) {
            if !pending
                && !path
                    .address
                    .previous
                    .and_then(|item| path.address.get(item.path()))
                    .is_some_and(|route| route.address == source.address)
            {
                return Err(Error::Address(Address::Cid {
                    address: source.address,
                }));
            }
            let key = path
                .address
                .try_observe(source.address, source.bytes, source.outer_bytes)
                .map_err(Error::Address)?;
            effects.insert(conn::Effects::TRANSMIT);
            return Ok(Some(key));
        }
        let Some(data) = source.challenge else {
            return if reply {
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
        let old = path.address.candidate;
        if old.is_some_and(|item| control.probe.has_response(item.path())) {
            return Err(Error::Address(Address::Cid {
                address: source.address,
            }));
        }
        if let Some(previous) = path.address.previous {
            if control.probe.has_response(previous.path())
                && path
                    .address
                    .get(previous.path())
                    .is_some_and(|path| path.address != active)
            {
                return Err(Error::Address(Address::Cid {
                    address: source.address,
                }));
            }
            path.expire_old(previous.path(), control)
                .map_err(Error::Peer)?;
            effects.insert(conn::Effects::TRANSMIT);
        }
        if let Some(old) = old {
            path.peer.try_abandon(control).map_err(Error::Peer)?;
            control.abandon(old.path());
            path.address.candidate = None;
            path.sweep(old.path(), control);
            effects.insert(conn::Effects::TRANSMIT);
        }
        let key = path
            .address
            .try_observe(source.address, source.bytes, source.outer_bytes)
            .map_err(Error::Address)?;
        let previous = match path.address.try_observe(active, 0, 0) {
            Ok(previous) => previous,
            Err(error) => {
                path.sweep(key, control);
                return Err(Error::Address(error));
            }
        };
        if let Err(error) = control.probe.try_pair(data, [key, previous]) {
            path.sweep(key, control);
            path.sweep(previous, control);
            return Err(Error::Probe(error));
        }
        path.peer.spare.reserve(false);
        path.address.candidate = Some(state::Candidate::new(key, deadline));
        path.address.previous = Some(state::Candidate::new(previous, deadline));
        effects.insert(conn::Effects::TRANSMIT);
        Ok(Some(key))
    }
}
