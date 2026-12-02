use crate::conn;
use crate::conn::output::control::journal::storage::{self, Set};
use crate::conn::output::control::{kind, owner, revision};
use crate::conn::output::{control, delivery};
use crate::conn::wire::path::local;
use o3::depot;
use o3::depot::arena::slab::key::Generation;
use o3::depot::{capacity::Count, queue::links};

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

enum Carrier {
    Empty,
    Vacant,
    Occupied(u32),
    Covered(Option<u32>),
}

impl Carrier {
    fn select(&mut self, phase: local::Publication, action: Option<Action>) -> Option<Action> {
        match (phase, action) {
            (_, None) => {
                if !matches!(self, Self::Covered(_)) {
                    *self = Self::Covered(None);
                }
                None
            }
            (local::Publication::Awaiting, Some(action)) => {
                let prior = match *self {
                    Self::Covered(Some(cost)) => cost,
                    _ => 0,
                };
                *self = Self::Covered(Some(prior + action.admission()));
                Some(action)
            }
            (local::Publication::Available, Some(action))
                if matches!(self, Self::Empty)
                    || matches!(self, Self::Vacant) && !matches!(action, Action::Insert) =>
            {
                *self = match action {
                    Action::Insert => Self::Vacant,
                    _ => Self::Occupied(action.admission()),
                };
                Some(action)
            }
            (local::Publication::Available, Some(_)) => None,
        }
    }

    fn admission(&self) -> Option<Count> {
        match *self {
            Self::Empty => None,
            Self::Vacant => Some(1),
            Self::Occupied(cost) => Some(cost),
            Self::Covered(required) => required,
        }
        .map(Count::new)
    }
}

impl Action {
    pub(super) fn admission(&self) -> u32 {
        match self {
            Self::Insert | Self::Retire(_) => 1,
            Self::Revise { .. } | Self::Recycle(_) => 0,
        }
    }

    pub(super) fn commit<Kind>(
        self,
        set: &mut Set,
        record: delivery::Control,
        owner: &mut Option<owner::Key<Kind>>,
    ) {
        match self {
            Self::Revise { index, next } => {
                // SAFETY: classification retains this exact row and next revision.
                unsafe { storage::raw::replace_at(set, index, next, record) };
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
        let Some(slot) = set.slots.get(parts.index(), parts.generation()) else {
            return Some(Self::Insert);
        };
        if slot.record == record {
            return None;
        }
        // SAFETY: the successful occupied lookup excludes the compact sentinel.
        let index = unsafe { depot::raw::Word::from_offset(parts.index() as usize) };
        let action = match slot.revision.checked_add(1) {
            Some(next) => Action::Revise { index, next },
            None if parts.generation().get() == owner::MAX => Action::Retire(index),
            None => Action::Recycle(index),
        };
        Some(action)
    }
}

pub(in crate::conn) fn needs_data(
    pending: &control::Pending,
    owner: Option<owner::Key<kind::MaxData>>,
    limit: crate::wire::varint::VarInt,
) -> bool {
    Action::classify(&pending.storage, owner, delivery::Control::MaxData(limit)).is_some()
}

pub(in crate::conn) fn admission(
    pending: &control::Pending,
    local: &local::State,
) -> Option<Count> {
    let mut carrier = Carrier::Empty;
    for (record, phase, owner) in local.announcements() {
        let action = Action::classify(
            &pending.storage,
            owner,
            delivery::Control::NewConnectionId(record),
        );
        let _ = carrier.select(phase, action);
    }
    carrier.admission()
}

pub(in crate::conn) fn queue_cids(
    pending: &mut control::Pending,
    local: &mut local::State,
) -> Result<(), control::Admission> {
    let mut changes = [const { None }; conn::MAX_ACTIVE_CONNECTION_IDS];
    let mut carrier = Carrier::Empty;
    let mut fallback = None;
    for (slot, (record, phase, owner)) in changes.iter_mut().zip(local.announcements_mut()) {
        let action = Action::classify(
            &pending.storage,
            *owner,
            delivery::Control::NewConnectionId(record),
        );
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
    pending.storage.try_reserve(records)?;
    let selected = match carrier {
        Carrier::Covered(_) => &mut changes[..],
        _ => std::slice::from_mut(&mut fallback),
    };
    for Change {
        owner,
        record,
        action,
    } in selected.iter_mut().flatten()
    {
        action.commit(
            &mut pending.storage,
            delivery::Control::NewConnectionId(*record),
            owner,
        );
    }
    Ok(())
}
