use crate::conn::wire::path::peer::{Cid, Selection};
use crate::{
    conn::{self, output::control},
    wire::varint,
};
use o3::depot::{array::copy, capacity};
use std::{iter, mem, num, slice};

pub(in crate::conn::wire::path) struct Spares {
    values: copy::Vec<Cid, { conn::MAX_ACTIVE_CONNECTION_IDS - 1 }>,
    selection: Selection<num::NonZero<u8>>,
}

impl Spares {
    pub(in crate::conn::wire::path::peer) fn new() -> Self {
        Self {
            values: copy::Vec::new(),
            selection: Selection::Idle,
        }
    }

    pub(in crate::conn::wire::path::peer) fn iter(&self) -> slice::Iter<'_, Cid> {
        self.values.iter()
    }

    pub(in crate::conn::wire::path::peer) fn is_previous(&self) -> bool {
        matches!(self.selection, Selection::Previous(_))
    }

    pub(in crate::conn::wire::path) fn selected(&self) -> Selection<&Cid> {
        // SAFETY: reserve/update issue slots from this prefix; every mutation
        // preserves the selected slot or clears it before changing the prefix.
        let get = |slot: num::NonZero<u8>| unsafe {
            self.values.get_unchecked(usize::from(slot.get()) - 1)
        };
        match self.selection {
            Selection::Idle => Selection::Idle,
            Selection::Candidate(slot) => Selection::Candidate(get(slot)),
            Selection::Previous(slot) => Selection::Previous(get(slot)),
        }
    }

    pub(in crate::conn::wire::path) fn reserve(&mut self, previous: bool) {
        if !matches!(self.selection, Selection::Idle) {
            return;
        }
        if let Some((index, _)) = self
            .values
            .iter()
            .enumerate()
            .min_by(|left, right| left.1.sequence.cmp(&right.1.sequence))
        {
            let slot = num::NonZero::<u8>::MIN.saturating_add(index as u8);
            self.selection = if previous {
                Selection::Previous(slot)
            } else {
                Selection::Candidate(slot)
            };
        }
    }

    pub(in crate::conn::wire::path::peer) fn mark_used(&mut self, dirty: &mut bool) {
        let (Selection::Candidate(slot) | Selection::Previous(slot)) = self.selection else {
            return;
        };
        // SAFETY: the retained selected slot admits this initialized value.
        let selected = unsafe { self.values.get_unchecked_mut(usize::from(slot.get()) - 1) };
        selected.mark_used(dirty);
    }

    pub(in crate::conn::wire::path::peer) fn try_take<const ACTIVATE: bool>(
        &mut self,
        state: &mut control::State,
        active: &mut Cid,
        retain: bool,
    ) -> Result<bool, capacity::Reason> {
        if ACTIVATE
            && retain
            && let Selection::Candidate(slot) = self.selection
        {
            // SAFETY: selection names an initialized element until update remaps the prefix.
            let selected = unsafe { self.values.get_unchecked_mut(usize::from(slot.get()) - 1) };
            mem::swap(active, selected);
            self.selection = Selection::Previous(slot);
            return Ok(true);
        }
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

    pub(in crate::conn::wire::path::peer) fn update(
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
            if chosen.is_some_and(|slot| *slot == source) {
                if keep {
                    selected = Some(position);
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

const _: () = assert!(conn::MAX_ACTIVE_CONNECTION_IDS - 1 < u8::MAX as usize);
const _: () = assert!(mem::size_of::<Selection<num::NonZero<u8>>>() == 2);
const _: () = assert!(mem::size_of::<Spares>() == 352);
