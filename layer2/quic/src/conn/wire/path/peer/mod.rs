use crate::conn::output::control;
use crate::wire::frame::decode;
use crate::{
    conn::{self, wire::path},
    runtime::mux::auth::Boundary,
    wire::{packet, varint},
};
use o3::depot::capacity;
use packet::cid;
use path::{origin, reset};
use std::{iter, mem};

mod sealed;
use sealed::spares::Spares;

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

impl AsRef<varint::VarInt> for Cid {
    fn as_ref(&self) -> &varint::VarInt {
        &self.sequence
    }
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
    pub(super) retire_prior_to: varint::VarInt,
    pub(super) reset_tokens_dirty: bool,
}

pub(in crate::conn) struct Replacement<'a>(&'a mut Cid, &'a cid::Id);

impl Replacement<'_> {
    pub(in crate::conn) fn commit(self) {
        let Self(active, id) = self;
        active.used = active.used && active.id == *id;
        active.id = *id;
    }
}

impl Peer {
    pub(super) fn new(initial: cid::Id) -> Self {
        Self {
            active: Cid {
                sequence: varint::VarInt::ZERO,
                id: initial,
                reset_token: None,
                used: false,
            },
            spare: Spares::new(),
            retire_prior_to: varint::VarInt::ZERO,
            reset_tokens_dirty: false,
        }
    }

    pub(in crate::conn) fn replacement<'a, A: Boundary, const RETRY: bool>(
        &'a mut self,
        origin: &origin::State,
        id: &'a cid::Id,
        keys: A::Peer,
    ) -> Result<Replacement<'a>, conn::Error> {
        if self.active.sequence != varint::VarInt::ZERO {
            return Err(conn::Error::ProtocolViolation);
        }
        origin.validate_id::<A, RETRY>(id, keys)?;
        Ok(Replacement(&mut self.active, id))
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
        if self.spare.is_previous() {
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
        if self
            .spare
            .try_take::<false>(state, &mut self.active, false)?
        {
            self.reset_tokens_dirty = true;
        }
        Ok(())
    }

    pub(super) fn try_activate(
        &mut self,
        state: &mut control::State,
        retain: bool,
    ) -> Result<path::Migration, capacity::Reason> {
        if self
            .spare
            .try_take::<true>(state, &mut self.active, retain)?
        {
            self.reset_tokens_dirty = true;
            Ok(path::Migration::Committed)
        } else {
            Ok(path::Migration::Pending)
        }
    }

    pub(super) fn accept<A: Boundary>(
        &mut self,
        (origin, keys): (&origin::State, A::Peer),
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
        origin
            .validate_id::<A, false>(&id, keys)
            .map_err(Error::Connection)?;
        let token = reset::Token::new(token);
        let prior = self.retire_prior_to.max(prior);
        let mut retained = 0;
        let mut known = false;
        let live = iter::once(&self.active).chain(self.spare.iter());
        for cid in live.clone() {
            if cid.sequence == sequence {
                if !cid.matches(id, token) {
                    return Err(Error::Connection(conn::Error::ProtocolViolation));
                }
                known = true;
            }
            retained += usize::from(cid.sequence >= prior);
        }
        let admit = !known && sequence.get() > control.probe.retired() && sequence >= prior;
        let obsolete = (!known && !admit).then_some((sequence, false));
        if retained == 0 && !admit {
            return Err(Error::Connection(conn::Error::ConnectionIdLimit));
        }

        let incoming = admit.then_some(Cid {
            sequence,
            id,
            reset_token: Some(token),
            used: false,
        });
        let removed = retained <= self.spare.iter().len();
        let changed = self.active.sequence < prior;
        let (next, result) = if changed {
            let selected = self.spare.selected();
            if let Selection::Candidate(cid) = selected
                && pending
                && cid.sequence >= prior
            {
                (Some(*cid), path::Migration::Committed)
            } else {
                let occupied = match selected {
                    Selection::Candidate(cid) | Selection::Previous(cid) if cid.used => {
                        Some(cid.sequence)
                    }
                    Selection::Idle | Selection::Candidate(_) | Selection::Previous(_) => None,
                };
                let next = self
                    .spare
                    .iter()
                    .filter(|cid| cid.sequence >= prior && Some(cid.sequence) != occupied)
                    .chain(&incoming)
                    .min_by_key(|cid| cid.sequence)
                    .ok_or(Error::Connection(conn::Error::ConnectionIdUnavailable))?;
                (Some(*next), path::Migration::Pending)
            }
        } else {
            (None, path::Migration::Pending)
        };
        if removed || obsolete.is_some() {
            control
                .probe
                .try_retire(
                    varint::VarInt::saturate(u128::from(prior.get().saturating_sub(1))),
                    removed
                        .then_some(live)
                        .into_iter()
                        .flatten()
                        .map(|cid| (cid.sequence, cid.sequence >= prior))
                        .chain(obsolete),
                )
                .map_err(|reason| match reason {
                    capacity::Reason::Full => Error::Connection(conn::Error::ConnectionIdLimit),
                    capacity::Reason::Allocation(_) => Error::Capacity(reason),
                })?;
        }
        let chosen = next.as_ref().map(|cid| cid.sequence);
        if removed {
            self.spare
                .update(prior, chosen, &mut self.reset_tokens_dirty);
        }
        if let Some(cid) = incoming
            && chosen != Some(cid.sequence)
        {
            self.spare
                .try_insert(cid, limit)
                .map_err(Error::Connection)?;
        }
        self.retire_prior_to = prior;
        if let Some(next) = next {
            self.active = next;
        }
        self.reset_tokens_dirty |= changed;
        Ok(result)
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
