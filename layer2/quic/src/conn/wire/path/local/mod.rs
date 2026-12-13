pub(crate) mod routes;

use std::{
    array::from_fn,
    mem::{needs_drop, size_of},
    num,
};

use o3::depot::array::{Index, bits};
use o3::mem;

use crate::conn::output::control::journal::storage::changes;
use crate::conn::output::{Derived, control};
use crate::{conn, security::secrets, wire::packet, wire::varint};

use control::kind;
use control::owner;
use packet::cid;

type Ordinal = Index<{ conn::MAX_ACTIVE_CONNECTION_IDS }>;
type Mask = bits::Set<Ordinal, { conn::MAX_ACTIVE_CONNECTION_IDS }>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Key {
    slot: Ordinal,
    generation: u32,
}

impl Key {
    const fn new(slot: Ordinal, epoch: u32) -> Self {
        Self {
            slot,
            generation: epoch,
        }
    }

    pub(in crate::conn) const fn slot_index(self) -> Ordinal {
        self.slot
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
struct Assigned {
    value: cid::Id,
    reset_token: [u8; 16],
}

type ControlKey = Option<owner::Key<kind::NewCid>>;

struct Cid {
    sequence: varint::VarInt,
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
    assigned: Option<Assigned>,
}

struct Set {
    slots: [Slot; conn::MAX_ACTIVE_CONNECTION_IDS],
    next_sequence: num::NonZero<u64>,
    largest_sent: varint::VarInt,
    target: u8,
    burned: Mask,
    issues: Mask,
}

impl Set {
    fn new(initial: cid::Id) -> Self {
        let slots = from_fn(|index| {
            if index == 0 {
                Slot {
                    generation: 0,
                    cid: mem::raw::Storage::filled(
                        Cid {
                            sequence: varint::VarInt::ZERO,
                            control: None,
                            phase: Phase::Available,
                        },
                        (),
                    ),
                    assigned: Some(Assigned {
                        value: initial,
                        reset_token: [0; 16],
                    }),
                }
            } else {
                Slot {
                    generation: 0,
                    cid: mem::raw::Storage::new(()),
                    assigned: None,
                }
            }
        });
        Self {
            slots,
            next_sequence: num::NonZero::<u64>::MIN,
            largest_sent: varint::VarInt::ZERO,
            target: 1,
            burned: Mask::EMPTY,
            issues: Mask::EMPTY,
        }
    }

    fn resolve(&self, key: Key) -> Option<(&Cid, &Assigned)> {
        let slot = key.slot.get(&self.slots);
        if slot.generation != key.generation {
            return None;
        }
        Some((slot.cid.get()?, slot.assigned.as_ref()?))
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

    fn fill(&mut self, removals: Mask) {
        let missing = self.missing();
        let blocked = removals.union(self.burned);
        let mut slots = Ordinal::iter().zip(&mut self.slots);
        for _ in 0..missing {
            let Some(sequence) = varint::VarInt::new(self.next_sequence.get()) else {
                break;
            };
            let Some((index, vacant)) = slots.find_map(|(index, slot)| {
                let vacant = slot.cid.vacant()?;
                (!blocked.contains(index)).then_some((index, vacant))
            }) else {
                break;
            };
            vacant.insert(Cid {
                sequence,
                control: None,
                phase: Phase::Awaiting,
            });
            self.issues.insert(index);
            self.next_sequence = num::NonZero::<u64>::MIN.saturating_add(sequence.get());
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rotation {
    Queued,
    Unavailable,
}

pub struct State {
    initial: cid::Id,
    cids: Set,
    removals: Mask,
    secret: Option<secrets::Reset>,
    pub(super) active_connection_id_limit: u64,
}

impl State {
    pub(super) fn new(initial: cid::Id, secret: Option<secrets::Reset>, limit: u64) -> Self {
        Self {
            initial,
            cids: Set::new(initial),
            removals: Mask::EMPTY,
            secret: if initial.is_empty() { None } else { secret },
            active_connection_id_limit: limit,
        }
    }

    pub(in crate::conn) fn cid(&self) -> cid::Ref<'_> {
        self.initial.as_ref_id()
    }

    pub(in crate::conn) const fn id(&self) -> cid::Id {
        self.initial
    }

    pub(in crate::conn) fn publish(&mut self, index: Ordinal) {
        if let Some(cid) = index.get_mut(&mut self.cids.slots).cid.get_mut()
            && cid.phase == Phase::Awaiting
        {
            cid.phase = Phase::Available;
            self.cids.largest_sent = self.cids.largest_sent.max(cid.sequence);
        }
    }

    pub(in crate::conn) fn is_dirty(&self) -> bool {
        !self.removals.union(self.cids.issues).is_empty()
    }

    pub(in crate::conn) fn identity(
        &self,
        key: Key,
    ) -> Option<(varint::VarInt, cid::Ref<'_>, [u8; 16])> {
        let (cid, assigned) = self.cids.resolve(key)?;
        Some((
            cid.sequence,
            assigned.value.as_ref_id(),
            assigned.reset_token,
        ))
    }

    pub fn cids(&self) -> impl Iterator<Item = (varint::VarInt, &[u8])> {
        self.cids.slots.iter().filter_map(|slot| {
            Some((
                slot.cid.get()?.sequence,
                slot.assigned.as_ref()?.value.as_slice(),
            ))
        })
    }

    pub(in crate::conn) fn issue(&mut self, limit: u64, derived: &mut Derived) {
        if self.secret.is_none() {
            return;
        }
        self.cids.target = limit.min(conn::MAX_ACTIVE_CONNECTION_IDS as u64) as u8;
        self.cids.fill(self.removals);
        if !self.cids.issues.is_empty() {
            derived.advertise();
        }
    }

    pub(in crate::conn) fn iter(
        &self,
    ) -> impl Iterator<Item = (Announcement, Publication, ControlKey)> {
        let prior = self.cids.watermark();
        Ordinal::iter()
            .zip(&self.cids.slots)
            .filter_map(move |(index, slot)| {
                let cid = slot.cid.get()?;
                let (record, phase) = cid.announce(
                    prior,
                    Key::new(index, slot.generation),
                    slot.assigned.as_ref(),
                )?;
                Some((record, phase, cid.control))
            })
    }

    pub(in crate::conn) fn iter_mut(
        &mut self,
    ) -> impl Iterator<Item = (Announcement, Publication, &mut ControlKey)> {
        let prior = self.cids.watermark();
        Ordinal::iter()
            .zip(&mut self.cids.slots)
            .filter_map(move |(index, slot)| {
                let cid = slot.cid.get_mut()?;
                let (record, phase) = cid.announce(
                    prior,
                    Key::new(index, slot.generation),
                    slot.assigned.as_ref(),
                )?;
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
        if self.secret.is_some() {
            self.cids.fill(self.removals);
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
        for (index, slot) in Ordinal::iter().zip(&mut self.cids.slots) {
            let Some(retired) = slot.cid.occupied() else {
                continue;
            };
            if retired.get().sequence != sequence {
                continue;
            }
            let key = Key::new(index, slot.generation);
            if routed == Some(key)
                || slot
                    .assigned
                    .as_ref()
                    .is_some_and(|assigned| assigned.value.as_slice() == dcid)
            {
                return Err(conn::Error::ProtocolViolation);
            }
            let (mut retired, _) = retired.take();
            self.removals.insert(index);
            self.cids.issues.remove(index);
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
