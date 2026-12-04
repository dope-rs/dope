use o3::depot::{self, array};
mod ordinal;
pub(crate) mod routes;

use std::{
    array::from_fn,
    mem::{needs_drop, size_of},
    num,
};

use o3::depot::queue::{links, tagged};
use o3::mem;

use crate::conn::output::control::journal::storage::changes;
use crate::conn::output::{Derived, control};
use crate::{conn, security::secrets, wire::packet, wire::varint};

use control::kind;
use control::owner;
use packet::cid;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(crate) struct Key(num::NonZero<u64>);

impl Key {
    pub(crate) const INITIAL: Self = Self(num::NonZero::<u64>::MIN);

    pub(crate) const fn slot(self) -> usize {
        ((self.0.get() as u32) - 1) as usize
    }

    pub(crate) fn slot_index(self) -> array::Index<{ conn::MAX_ACTIVE_CONNECTION_IDS }> {
        array::Index::from_bit(ordinal::Ordinal::from_key(self))
    }

    pub(in crate::conn) const fn generation(self) -> u32 {
        (self.0.get() >> 32) as u32
    }
}

/// An issued CID with an ordered retirement watermark.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) struct Announcement {
    sequence: varint::VarInt,
    retire: varint::VarInt,
    key: Key,
}

impl Announcement {
    pub(in crate::conn) const fn sequence(self) -> varint::VarInt {
        self.sequence
    }

    pub(in crate::conn) const fn retire(self) -> varint::VarInt {
        self.retire
    }

    pub(in crate::conn) const fn key(self) -> Key {
        self.key
    }
}

/// The one CID value retained through detached, linked, and retiring phases.
pub(crate) struct Assigned {
    value: cid::Id,
    local: Option<Key>,
    hook: tagged::raw::Hook,
}

impl Assigned {
    pub(crate) fn new(value: cid::Id, local: Option<Key>, index: links::Index) -> Self {
        Self {
            value,
            local,
            hook: tagged::raw::Hook::new(index),
        }
    }

    pub(crate) const fn value(&self) -> cid::Id {
        self.value
    }

    pub(crate) const fn local(&self) -> Option<Key> {
        self.local
    }

    pub(crate) const fn hook(&self) -> &tagged::raw::Hook {
        &self.hook
    }
}

type ControlKey = Option<owner::Key<kind::NewCid>>;

struct Cid {
    sequence: varint::VarInt,
    reset_token: [u8; 16],
    control: ControlKey,
    phase: Phase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Phase {
    /// The route exists locally, but no committed packet has advertised it.
    Awaiting,
    /// At least one committed packet made the CID usable by the peer.
    Available,
    /// Excluded from the next retirement watermark until the peer retires it.
    Retiring,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum Publication {
    Awaiting,
    Available,
}

impl Cid {
    fn announce(
        &self,
        prior: varint::VarInt,
        key: Key,
        assigned: Option<&Assigned>,
    ) -> Option<(Announcement, Publication)> {
        let phase = match self.phase {
            Phase::Awaiting => Publication::Awaiting,
            Phase::Available => Publication::Available,
            Phase::Retiring => return None,
        };
        if self.sequence == varint::VarInt::ZERO || self.sequence < prior || assigned.is_none() {
            return None;
        }
        Some((
            Announcement {
                sequence: self.sequence,
                retire: prior,
                key,
            },
            phase,
        ))
    }
}

struct Slot {
    generation: u32,
    cid: mem::raw::Storage<Cid>,
    node: mem::raw::Storage<Assigned>,
}

struct Set {
    slots: [Slot; conn::MAX_ACTIVE_CONNECTION_IDS],
    next_sequence: num::NonZero<u64>,
    largest_sent: varint::VarInt,
    target: u8,
    burned: u8,
}

impl Set {
    fn new(initial: cid::Id) -> Self {
        let slots = from_fn(|index| Slot {
            generation: 0,
            cid: if index == 0 {
                mem::raw::Storage::filled(
                    Cid {
                        sequence: varint::VarInt::ZERO,
                        reset_token: [0; 16],
                        control: None,
                        phase: Phase::Available,
                    },
                    (),
                )
            } else {
                mem::raw::Storage::new(())
            },
            node: if index == 0 {
                mem::raw::Storage::filled(
                    Assigned::new(
                        initial,
                        Some(Key::INITIAL),
                        links::Index::from(num::NonZero::<u32>::MIN),
                    ),
                    (),
                )
            } else {
                mem::raw::Storage::new(())
            },
        });
        Self {
            slots,
            next_sequence: num::NonZero::<u64>::MIN,
            largest_sent: varint::VarInt::ZERO,
            target: 1,
            burned: 0,
        }
    }

    fn resolve(&self, key: Key) -> Option<(&Cid, &Assigned)> {
        let slot = self.slots.get(key.slot())?;
        if slot.generation != key.generation() {
            return None;
        }
        Some((slot.cid.get()?, slot.node.get()?))
    }

    fn iter(&self) -> impl Iterator<Item = &Cid> {
        self.slots.iter().filter_map(|slot| slot.cid.get())
    }

    fn missing(&self) -> usize {
        let usable = self
            .iter()
            .filter(|cid| cid.phase != Phase::Retiring)
            .count();
        usize::from(self.target).saturating_sub(usable)
    }

    fn watermark(&self) -> varint::VarInt {
        self.iter()
            .filter(|cid| cid.phase != Phase::Retiring)
            .map(|cid| cid.sequence)
            .min()
            .unwrap_or(varint::VarInt::ZERO)
    }

    fn fill(&mut self, issuance: &mut Issuance, removals: u8) {
        for _ in 0..self.missing() {
            let Some(sequence) = varint::VarInt::new(self.next_sequence.get()) else {
                break;
            };
            let next = num::NonZero::<u64>::MIN.saturating_add(sequence.get());
            let Some((index, vacant)) =
                ordinal::Ordinal::iter()
                    .zip(&mut self.slots)
                    .find_map(|(index, slot)| {
                        let vacant = slot.cid.vacant()?;
                        if (removals | self.burned) & index.bit() != 0
                            || (index.get() == 0 && slot.generation == 0)
                        {
                            return None;
                        }
                        Some((index, vacant))
                    })
            else {
                break;
            };
            vacant.insert(Cid {
                sequence,
                reset_token: [0; 16],
                control: None,
                phase: Phase::Awaiting,
            });
            issuance.issues |= index.bit();
            self.next_sequence = next;
        }
    }
}

struct Issuance {
    secret: secrets::Reset,
    issues: u8,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rotation {
    Queued,
    Unavailable,
}

pub struct State {
    initial: cid::Id,
    cids: Set,
    removals: u8,
    issuance: mem::raw::Storage<Issuance>,
    pub(super) active_connection_id_limit: u64,
}

impl State {
    pub(super) fn new(initial: cid::Id, secret: Option<secrets::Reset>, limit: u64) -> Self {
        let issuance = match secret {
            Some(secret) => (!initial.is_empty()).then_some(Issuance { secret, issues: 0 }),
            None => None,
        };
        Self {
            initial,
            cids: Set::new(initial),
            removals: 0,
            issuance: match issuance {
                Some(value) => mem::raw::Storage::filled(value, ()),
                None => mem::raw::Storage::new(()),
            },
            active_connection_id_limit: limit,
        }
    }

    pub(in crate::conn) fn cid(&self) -> cid::Ref<'_> {
        self.initial.as_ref_id()
    }

    pub(in crate::conn) const fn id(&self) -> cid::Id {
        self.initial
    }

    pub(in crate::conn) fn is_dirty(&self) -> bool {
        self.removals != 0 || self.issuance.get().is_some_and(|issue| issue.issues != 0)
    }

    pub(in crate::conn) fn identity(
        &self,
        key: Key,
    ) -> Option<(varint::VarInt, cid::Ref<'_>, [u8; 16])> {
        let (cid, node) = self.cids.resolve(key)?;
        Some((cid.sequence, node.value.as_ref_id(), cid.reset_token))
    }

    pub fn cids(&self) -> impl Iterator<Item = (varint::VarInt, &[u8])> {
        self.cids
            .slots
            .iter()
            .filter_map(|slot| Some((slot.cid.get()?.sequence, slot.node.get()?.value.as_slice())))
    }

    pub(in crate::conn) fn issue(&mut self, limit: u64, derived: &mut Derived) {
        let Some(issuance) = self.issuance.get_mut() else {
            return;
        };
        self.cids.target = limit.min(conn::MAX_ACTIVE_CONNECTION_IDS as u64) as u8;
        self.cids.fill(issuance, self.removals);
        if issuance.issues != 0 {
            derived.advertise();
        }
    }

    pub(in crate::conn) fn iter(
        &self,
    ) -> impl Iterator<Item = (Announcement, Publication, ControlKey)> {
        let prior = self.cids.watermark();
        ordinal::Ordinal::iter()
            .zip(&self.cids.slots)
            .filter_map(move |(index, slot)| {
                let cid = slot.cid.get()?;
                let (record, phase) =
                    cid.announce(prior, index.key(slot.generation), slot.node.get())?;
                Some((record, phase, cid.control))
            })
    }

    pub(in crate::conn) fn iter_mut(
        &mut self,
    ) -> impl Iterator<Item = (Announcement, Publication, &mut ControlKey)> {
        let prior = self.cids.watermark();
        ordinal::Ordinal::iter()
            .zip(&mut self.cids.slots)
            .filter_map(move |(index, slot)| {
                let cid = slot.cid.get_mut()?;
                let (record, phase) =
                    cid.announce(prior, index.key(slot.generation), slot.node.get())?;
                Some((record, phase, &mut cid.control))
            })
    }

    pub(in crate::conn) fn rotate(
        &mut self,
        control: &control::State,
        derived: &mut Derived,
    ) -> Rotation {
        if self.cids.iter().any(|cid| cid.phase == Phase::Retiring) {
            return Rotation::Unavailable;
        }
        let Some((victim, seq)) = self
            .cids
            .slots
            .iter()
            .enumerate()
            .filter_map(|(index, slot)| slot.cid.get().map(|cid| (index, cid.sequence)))
            .min_by_key(|item| item.1)
        else {
            return Rotation::Unavailable;
        };
        let has_next = self.cids.slots.iter().any(|slot| {
            slot.cid
                .get()
                .is_some_and(|cid| cid.sequence > seq && cid.sequence <= self.cids.largest_sent)
        });
        if !has_next {
            return Rotation::Unavailable;
        }
        let Some(slot) = self.cids.slots.get_mut(victim) else {
            return Rotation::Unavailable;
        };
        let Some(cid) = slot.cid.get_mut() else {
            return Rotation::Unavailable;
        };
        cid.phase = Phase::Retiring;
        if let Some(issuance) = self.issuance.get_mut() {
            self.cids.fill(issuance, self.removals);
        }
        if changes::admission(control, self).is_some() {
            derived.advertise();
        }
        Rotation::Queued
    }

    pub(in crate::conn) fn retire(
        &mut self,
        sequence: varint::VarInt,
        routed: Option<Key>,
        dcid: &[u8],
        control: &mut control::State,
        derived: &mut Derived,
    ) -> Result<(), conn::Error> {
        if self.initial.as_slice().is_empty() || sequence > self.cids.largest_sent {
            return Err(conn::Error::ProtocolViolation);
        }
        for (index, slot) in ordinal::Ordinal::iter().zip(&mut self.cids.slots) {
            let Some(retired) = slot.cid.occupied() else {
                continue;
            };
            if retired.get().sequence != sequence {
                continue;
            }
            let key = index.key(slot.generation);
            if routed == Some(key)
                || slot
                    .node
                    .get()
                    .is_some_and(|node| node.value.as_slice() == dcid)
            {
                return Err(conn::Error::ProtocolViolation);
            }
            let (mut retired, _) = retired.take();
            self.removals |= index.bit();
            control.storage.remove(&mut retired.control);
            if self.cids.missing() != 0 {
                derived.advertise();
            }
            return Ok(());
        }
        Ok(())
    }
}

const _: () = {
    assert!(size_of::<Announcement>() == 24);
    assert!(size_of::<Option<Announcement>>() == 24);
    assert!(conn::MAX_ACTIVE_CONNECTION_IDS <= u32::MAX as usize);
    assert!(size_of::<Phase>() == 1);
    assert!(!needs_drop::<Phase>());
};

// SAFETY: successful encoding retained this original initialized metadata and
// generation under the packet's exclusive owner until publication.
unsafe impl depot::raw::Project<array::Index<{ conn::MAX_ACTIVE_CONNECTION_IDS }>> for &mut State {
    type Output = ();

    unsafe fn project(self, index: array::Index<{ conn::MAX_ACTIVE_CONNECTION_IDS }>) {
        let cell = &mut index.get_mut(&mut self.cids.slots).cid;
        let mut cid: mem::raw::Occupied<'_, Cid> =
            unsafe { depot::raw::Project::<_, Cid>::project(cell, ()) };
        let cid = cid.get_mut();
        if cid.phase == Phase::Awaiting {
            cid.phase = Phase::Available;
        }
        self.cids.largest_sent = self.cids.largest_sent.max(cid.sequence);
    }
}
