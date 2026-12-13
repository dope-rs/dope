use crate::conn::wire::path::peer::{Cid, Selection};
use crate::{
    conn::{self, output::control},
    wire::varint,
};
use o3::depot::{
    array::{Index, copy},
    capacity,
};
use std::{iter, mem, slice};

const LIMIT: usize = conn::MAX_ACTIVE_CONNECTION_IDS - 1;

pub(in crate::conn::wire::path) struct Spares {
    values: copy::Selected<Cid, bool, LIMIT>,
}

impl Spares {
    pub(in crate::conn::wire::path::peer) fn new() -> Self {
        Self {
            values: copy::Selected::default(),
        }
    }

    pub(in crate::conn::wire::path::peer) fn iter(&self) -> slice::Iter<'_, Cid> {
        self.values.as_slice().iter()
    }

    pub(in crate::conn::wire::path::peer) fn is_previous(&self) -> bool {
        matches!(self.values.selected(), Some((true, _)))
    }

    pub(in crate::conn::wire::path) fn selected(&self) -> Selection<&Cid> {
        match self.values.selected() {
            Some((false, cid)) => Selection::Candidate(cid),
            Some((true, cid)) => Selection::Previous(cid),
            None => Selection::Idle,
        }
    }

    pub(in crate::conn::wire::path) fn reserve(&mut self, previous: bool) {
        self.values.reserve_min::<varint::VarInt>(previous);
    }

    pub(in crate::conn::wire::path::peer) fn mark_used(&mut self, dirty: &mut bool) {
        if let Some((_, cid)) = self.values.selected_mut() {
            cid.mark_used(dirty);
        }
    }

    pub(in crate::conn::wire::path::peer) fn try_take<const ACTIVATE: bool>(
        &mut self,
        state: &mut control::State,
        active: &mut Cid,
        retain: bool,
    ) -> Result<bool, capacity::Reason> {
        let Some((previous, cid)) = self.values.selected_mut() else {
            return Ok(false);
        };
        if ACTIVATE && retain && !*previous {
            mem::swap(active, cid);
            *previous = true;
            return Ok(true);
        }
        if !cid.used && (*previous || !ACTIVATE) {
            self.values.deselect();
            return Ok(false);
        }
        let retire = if ACTIVATE {
            active.sequence
        } else {
            cid.sequence
        };
        state
            .probe
            .try_retire(retire, iter::once((retire, false)))?;
        if ACTIVATE {
            *active = *cid;
        }
        self.values.remove();
        Ok(true)
    }

    pub(in crate::conn::wire::path::peer) fn update(
        &mut self,
        prior: varint::VarInt,
        next: Option<varint::VarInt>,
        dirty: &mut bool,
    ) {
        let mut sift = self.values.sift();
        while let Some(row) = sift.row() {
            let cid = row.get();
            if cid.sequence >= prior && next != Some(cid.sequence) {
                row.keep();
            } else if row.is_selected() {
                *dirty |= cid.used;
            }
        }
    }

    pub(in crate::conn::wire::path::peer) fn try_insert(
        &mut self,
        cid: Cid,
        limit: u64,
    ) -> Result<(), conn::Error> {
        self.values
            .vacancy()
            .filter(|slot| slot.as_slice().len() as u64 + 2 <= limit)
            .ok_or(conn::Error::ConnectionIdLimit)?
            .insert(cid);
        Ok(())
    }
}

const _: () = assert!(LIMIT < u8::MAX as usize);
const _: () = assert!(mem::size_of::<Option<(Index<LIMIT>, bool)>>() == 2);
const _: () = assert!(mem::size_of::<Spares>() == 352);
