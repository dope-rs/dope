mod rows;
pub(super) mod set;
use crate::conn::{
    self,
    machine::storage::compact,
    output::{control, delivery},
    wire::path::local,
};
use control::journal::storage::{self, changes::Carrier};
use control::{kind, owner, revision};
use o3::depot::{arena::slab::key::Generation, capacity::Count, queue::links};
use set::Set;
use std::slice;

type Table = compact::raw::Core<storage::Slot, Generation<{ owner::MAX }>>;

struct Change<'a> {
    owner: &'a mut Option<owner::Key<kind::NewCid>>,
    record: local::Announcement,
    action: Action,
}

#[derive(Clone, Copy)]
pub(super) enum Action {
    Insert,
    Revise {
        index: links::Index,
        next: Generation<{ revision::MAX }>,
    },
    Recycle(links::Index),
    Retire(links::Index),
}

impl Action {
    pub(super) fn admission(&self) -> u32 {
        match self {
            Self::Insert | Self::Retire(_) => 1,
            Self::Revise { .. } | Self::Recycle(_) => 0,
        }
    }

    fn commit<Kind>(
        self,
        set: &mut Set,
        record: delivery::Control,
        owner: &mut Option<owner::Key<Kind>>,
    ) {
        match self {
            Self::Revise { index, next } => {
                // SAFETY: classification retains this exact row and next revision.
                let (_, slot) = unsafe { storage::raw::entry(set, index) };
                let old = (control::kind(slot.record), slot.status);
                unsafe { storage::raw::replace_at(set, index, old, next, record) };
                return;
            }
            Self::Recycle(index) | Self::Retire(index) => {
                // SAFETY: this classified member remains in the same root.
                let (_, slot) = unsafe { storage::raw::entry(set, index) };
                let lane = control::kind(slot.record);
                let status = slot.status;
                unsafe { storage::raw::remove_at(set, index, lane, status) };
            }
            Self::Insert => {}
        }
        // SAFETY: the whole change group completed its original capacity admission.
        *owner = Some(unsafe { storage::raw::insert(set, record) });
    }

    pub(super) fn classify<Kind>(
        set: &Set,
        owner: Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Option<Self> {
        let Some(owner) = owner else {
            return Some(Self::Insert);
        };
        let parts = owner.inner();
        let Some((index, slot)) = set.rows.locate(parts) else {
            return Some(Self::Insert);
        };
        if slot.record == record {
            return None;
        }
        let action = match slot.revision.checked_add(1) {
            Some(next) => Action::Revise { index, next },
            None if parts.generation().get() == owner::MAX => Action::Retire(index),
            None => Action::Recycle(index),
        };
        Some(action)
    }
}

pub(super) fn queue_cids(
    set: &mut Set,
    local: &mut local::State,
) -> Result<(), control::Admission> {
    let mut changes = [const { None }; conn::MAX_ACTIVE_CONNECTION_IDS];
    let mut carrier = Carrier::Empty;
    let mut fallback = None;
    for (slot, (record, phase, owner)) in changes.iter_mut().zip(local.iter_mut()) {
        let action = Action::classify(set, *owner, delivery::Control::NewConnectionId(record));
        if let Some(action) = carrier.select(phase, action) {
            let target = match phase {
                local::Publication::Awaiting => slot,
                local::Publication::Available => &mut fallback,
            };
            *target = Some(Change {
                owner,
                record,
                action,
            });
        }
    }
    let Some(records) = carrier.admission() else {
        return Ok(());
    };
    if records != Count::EMPTY {
        set.rows.try_reserve(records)?;
    }
    let selected = match carrier {
        Carrier::Covered(_) => &mut changes[..],
        _ => slice::from_mut(&mut fallback),
    };
    for Change {
        owner,
        record,
        action,
    } in selected.iter_mut().flatten()
    {
        action.commit(set, delivery::Control::NewConnectionId(*record), owner);
    }
    Ok(())
}
