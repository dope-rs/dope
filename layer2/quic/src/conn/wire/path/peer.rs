use crate::conn::output::control;
use crate::wire::frame::decode;
use crate::{
    conn::{self, wire::path},
    runtime::routing,
    wire::{packet, varint},
};
use o3::depot::{array::copy, capacity};
use packet::cid;
use path::reset;
use std::{iter, mem, num, ops};

pub(in crate::conn) enum Error {
    Connection(conn::Error),
    Capacity(capacity::Reason),
}

#[derive(Clone, Copy)]
pub(super) struct Cid {
    pub(super) sequence: varint::VarInt,
    pub(super) id: cid::Id,
    pub(super) reset_token: Option<reset::Token>,
    pub(super) used: bool,
}

impl Cid {
    pub(super) fn matches(&self, id: cid::Id, token: reset::Token) -> bool {
        self.id == id && self.reset_token.is_some_and(|known| token.matches(known))
    }

    pub(super) fn token(&self) -> Option<&reset::Token> {
        if self.used {
            self.reset_token.as_ref()
        } else {
            None
        }
    }

    fn mark_used(&mut self, dirty: &mut bool) {
        if !self.used {
            self.used = true;
            *dirty |= self.reset_token.is_some();
        }
    }
}

pub(in crate::conn) struct Peer {
    pub(super) active: Cid,
    pub(super) spare: Spares,
    shard: Option<routing::Shard>,
    pub(super) retire_prior_to: varint::VarInt,
    pub(super) reset_tokens_dirty: bool,
}

impl Peer {
    pub(super) fn new(initial: cid::Id, shard: Option<routing::Shard>) -> Self {
        Self {
            active: Cid {
                sequence: varint::VarInt::ZERO,
                id: initial,
                reset_token: None,
                used: false,
            },
            spare: Spares::new(),
            shard,
            retire_prior_to: varint::VarInt::ZERO,
            reset_tokens_dirty: false,
        }
    }

    pub(in crate::conn) fn validate_id(&self, id: cid::Ref<'_>) -> Result<(), conn::Error> {
        if !routing::matches_peer(self.shard, id) {
            return Err(conn::Error::ProtocolViolation);
        }
        Ok(())
    }

    pub(in crate::conn) fn set_id(&mut self, id: cid::Id) -> Result<(), conn::Error> {
        self.validate_id(id.as_ref_id())?;
        if self.active.sequence != varint::VarInt::ZERO {
            return Err(conn::Error::ProtocolViolation);
        }
        self.active.used = self.active.used && self.active.id == id;
        self.active.id = id;
        Ok(())
    }

    pub(in crate::conn) const fn is_dirty(&self) -> bool {
        self.reset_tokens_dirty
    }

    pub(super) fn take_tokens(&mut self) -> Option<[Option<&reset::Token>; 2]> {
        if !self.reset_tokens_dirty {
            return None;
        }
        self.reset_tokens_dirty = false;
        let spare = match self.spare.selected() {
            Selection::Candidate(cid) | Selection::Previous(cid) => cid.token(),
            Selection::Idle => None,
        };
        Some([self.active.token(), spare])
    }

    pub(in crate::conn) const fn id(&self) -> &cid::Id {
        &self.active.id
    }

    pub(in crate::conn) fn spare(&self) -> Option<&cid::Id> {
        match self.spare.selected() {
            Selection::Candidate(cid) => Some(&cid.id),
            Selection::Idle | Selection::Previous(_) => None,
        }
    }

    pub(in crate::conn) fn previous(&self) -> Option<&cid::Id> {
        match self.spare.selected() {
            Selection::Previous(cid) => Some(&cid.id),
            Selection::Idle | Selection::Candidate(_) => None,
        }
    }

    pub(super) fn release_old(
        &mut self,
        state: &mut control::State,
    ) -> Result<(), capacity::Reason> {
        if matches!(self.spare.selection, Selection::Previous(_)) {
            self.try_abandon(state)?;
        }
        Ok(())
    }

    pub(super) fn use_active(&mut self) {
        self.active.mark_used(&mut self.reset_tokens_dirty);
    }

    pub(super) fn use_selected(&mut self) {
        self.spare.mark_used(&mut self.reset_tokens_dirty);
    }

    pub(super) fn try_abandon(
        &mut self,
        state: &mut control::State,
    ) -> Result<(), capacity::Reason> {
        if self.spare.try_take::<false>(state, &mut self.active)? {
            self.reset_tokens_dirty = true;
        }
        Ok(())
    }

    pub(super) fn try_activate(
        &mut self,
        state: &mut control::State,
        retain: bool,
    ) -> Result<path::Migration, capacity::Reason> {
        if retain && let Selection::Candidate(slot) = self.spare.selection {
            // SAFETY: selection retains this initialized slot; swapping preserves its prefix.
            let selected = unsafe {
                self.spare
                    .values
                    .get_unchecked_mut(usize::from(slot.0.get()) - 1)
            };
            mem::swap(&mut self.active, selected);
            self.spare.selection = Selection::Previous(slot);
            self.reset_tokens_dirty = true;
            return Ok(path::Migration::Committed);
        }
        if self.spare.try_take::<true>(state, &mut self.active)? {
            self.reset_tokens_dirty = true;
            Ok(path::Migration::Committed)
        } else {
            Ok(path::Migration::Pending)
        }
    }

    pub(super) fn accept(
        &mut self,
        update: decode::Notice<cid::Id>,
        retire: decode::Retire,
        limit: u64,
        pending: bool,
        control: &mut control::State,
    ) -> Result<path::Migration, Error> {
        let (sequence, prior) = retire.into_parts();
        let (id, token) = update.into_parts();
        if self.active.id.is_empty() {
            return Err(Error::Connection(conn::Error::ProtocolViolation));
        }
        self.validate_id(id.as_ref_id())
            .map_err(Error::Connection)?;
        let token = reset::Token::new(token);
        let known = if self.active.sequence == sequence {
            Some(&self.active)
        } else {
            self.spare.iter().find(|cid| cid.sequence == sequence)
        };
        if let Some(existing) = known
            && !existing.matches(id, token)
        {
            return Err(Error::Connection(conn::Error::ProtocolViolation));
        }
        let known = known.is_some();
        let prior = self.retire_prior_to.max(prior);

        let retained = usize::from(self.active.sequence >= prior)
            + self
                .spare
                .iter()
                .filter(|cid| cid.sequence >= prior)
                .count();
        let admit = !known && sequence.get() > control.probe.retired() && sequence >= prior;
        let obsolete = (!known && !admit).then_some((sequence, false));
        let total = retained + usize::from(admit);
        if total == 0 || total as u64 > limit {
            return Err(Error::Connection(conn::Error::ConnectionIdLimit));
        }

        let incoming = admit.then_some(Cid {
            sequence,
            id,
            reset_token: Some(token),
            used: false,
        });
        let changed = self.active.sequence < prior;
        let selected = self.spare.selected();
        let occupied = match selected {
            Selection::Candidate(cid) | Selection::Previous(cid) if cid.used => Some(cid.sequence),
            Selection::Idle | Selection::Candidate(_) | Selection::Previous(_) => None,
        };
        let promoted = match selected {
            Selection::Candidate(cid) if pending && changed && cid.sequence >= prior => Some(*cid),
            _ => None,
        };
        let next = if changed {
            Some(
                promoted
                    .or_else(|| {
                        self.spare
                            .iter()
                            .filter(|cid| cid.sequence >= prior && Some(cid.sequence) != occupied)
                            .copied()
                            .chain(incoming)
                            .min_by_key(|cid| cid.sequence)
                    })
                    .ok_or(Error::Connection(conn::Error::ConnectionIdUnavailable))?,
            )
        } else {
            None
        };
        if prior > self.retire_prior_to || obsolete.is_some() {
            control
                .probe
                .try_retire(
                    varint::VarInt::saturate(u128::from(prior.get().saturating_sub(1))),
                    iter::once((self.active.sequence, self.active.sequence >= prior))
                        .chain(
                            self.spare
                                .iter()
                                .map(|cid| (cid.sequence, cid.sequence >= prior)),
                        )
                        .chain(obsolete),
                )
                .map_err(|reason| match reason {
                    capacity::Reason::Full => Error::Connection(conn::Error::ConnectionIdLimit),
                    capacity::Reason::Allocation(_) => Error::Capacity(reason),
                })?;
        }
        self.retire_prior_to = prior;
        self.spare
            .update(prior, next, incoming, &mut self.reset_tokens_dirty);
        if let Some(next) = next {
            self.active = next;
        }
        self.reset_tokens_dirty |= changed;
        Ok(if promoted.is_some() {
            path::Migration::Committed
        } else {
            path::Migration::Pending
        })
    }

    pub(in crate::conn) fn set_token(&mut self, token: [u8; 16]) {
        if self.active.sequence != varint::VarInt::ZERO {
            return;
        }
        let token = reset::Token::new(token);
        if !self
            .active
            .reset_token
            .is_some_and(|known| token.matches(known))
        {
            self.active.reset_token = Some(token);
            self.reset_tokens_dirty |= self.active.used;
        }
    }
}

const _: () = assert!(mem::size_of::<cid::Id>() == 21);
const _: () = assert!(mem::size_of::<Cid>() == 48);
const _: () = assert!(mem::size_of::<Peer>() == 416);

pub(super) enum Selection<T> {
    Idle,
    Candidate(T),
    Previous(T),
}

#[derive(Clone, Copy)]
struct Slot(num::NonZero<u8>);

pub(super) struct Spares {
    values: copy::Vec<Cid, { conn::MAX_ACTIVE_CONNECTION_IDS - 1 }>,
    selection: Selection<Slot>,
}

impl Spares {
    fn new() -> Self {
        Self {
            values: copy::Vec::new(),
            selection: Selection::Idle,
        }
    }

    pub(super) fn selected(&self) -> Selection<&Cid> {
        // SAFETY: reserve/update issue slots from this prefix; every mutation
        // preserves the selected slot or clears it before changing the prefix.
        let get = |slot: Slot| unsafe { self.values.get_unchecked(usize::from(slot.0.get()) - 1) };
        match self.selection {
            Selection::Idle => Selection::Idle,
            Selection::Candidate(slot) => Selection::Candidate(get(slot)),
            Selection::Previous(slot) => Selection::Previous(get(slot)),
        }
    }

    pub(super) fn reserve(&mut self, previous: bool) {
        if !matches!(self.selection, Selection::Idle) {
            return;
        }
        if let Some((index, _)) = self
            .values
            .iter()
            .enumerate()
            .min_by(|left, right| left.1.sequence.cmp(&right.1.sequence))
        {
            let slot = Slot(num::NonZero::<u8>::MIN.saturating_add(index as u8));
            self.selection = if previous {
                Selection::Previous(slot)
            } else {
                Selection::Candidate(slot)
            };
        }
    }

    fn mark_used(&mut self, dirty: &mut bool) {
        let (Selection::Candidate(slot) | Selection::Previous(slot)) = self.selection else {
            return;
        };
        // SAFETY: the retained selected slot admits this initialized value.
        let selected = unsafe { self.values.get_unchecked_mut(usize::from(slot.0.get()) - 1) };
        selected.mark_used(dirty);
    }

    fn try_take<const ACTIVATE: bool>(
        &mut self,
        state: &mut control::State,
        active: &mut Cid,
    ) -> Result<bool, capacity::Reason> {
        let cid = match self.selected() {
            Selection::Candidate(cid) if cid.used || ACTIVATE => *cid,
            Selection::Previous(cid) if cid.used => *cid,
            Selection::Idle | Selection::Candidate(_) | Selection::Previous(_) => {
                self.selection = Selection::Idle;
                return Ok(false);
            }
        };
        state.probe.try_retire(
            if ACTIVATE {
                active.sequence
            } else {
                cid.sequence
            },
            iter::once((active.sequence, !ACTIVATE)).chain(
                self.values
                    .iter()
                    .map(|other| (other.sequence, ACTIVATE || other.sequence != cid.sequence)),
            ),
        )?;
        if ACTIVATE {
            *active = cid;
        }
        self.selection = Selection::Idle;
        self.values.retain(|other| other.sequence != cid.sequence);
        Ok(true)
    }

    pub(super) fn update(
        &mut self,
        prior: varint::VarInt,
        next: Option<Cid>,
        incoming: Option<Cid>,
        dirty: &mut bool,
    ) {
        let chosen = match &self.selection {
            Selection::Idle => None,
            Selection::Candidate(slot) | Selection::Previous(slot) => Some(slot),
        };
        let mut source = num::NonZero::<u8>::MIN;
        let mut position = num::NonZero::<u8>::MIN;
        let mut selected = None;
        self.values.retain(|cid| {
            let keep = cid.sequence >= prior
                && !next.is_some_and(|active| active.sequence == cid.sequence);
            if chosen.is_some_and(|slot| slot.0 == source) {
                if keep {
                    selected = Some(Slot(position));
                } else {
                    *dirty |= cid.used;
                }
            }
            if keep {
                position = position.saturating_add(1);
            }
            source = source.saturating_add(1);
            keep
        });
        self.selection = match self.selection {
            Selection::Idle => Selection::Idle,
            Selection::Candidate(_) => selected.map_or(Selection::Idle, Selection::Candidate),
            Selection::Previous(_) => selected.map_or(Selection::Idle, Selection::Previous),
        };
        if let Some(cid) = incoming
            && !next.is_some_and(|active| active.sequence == cid.sequence)
        {
            let Some(vacant) = self.values.vacancy() else {
                unreachable!("cidlimit")
            };
            vacant.insert(cid);
        }
    }
}

impl ops::Deref for Spares {
    type Target = copy::Vec<Cid, { conn::MAX_ACTIVE_CONNECTION_IDS - 1 }>;

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

const _: () = assert!(conn::MAX_ACTIVE_CONNECTION_IDS - 1 < u8::MAX as usize);
const _: () = assert!(mem::size_of::<Selection<Slot>>() == 2);
const _: () = assert!(mem::size_of::<Spares>() == 352);
