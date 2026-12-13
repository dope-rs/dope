use crate::conn::{
    self,
    output::{control, delivery},
    wire::path::local,
};
use crate::wire::varint::VarInt;
use control::{
    journal::storage::{self, Id, Set, Version},
    kind, owner,
};
use o3::depot::capacity::Count;
use std::{borrow::Borrow, slice};

type Owner = Option<owner::Key<kind::NewCid>>;

enum Action<T> {
    Insert(T),
    Revise(Id, Version),
    Recycle(T),
    Retire(T),
}

impl<T> Action<T> {
    fn admission(&self) -> u32 {
        match self {
            Self::Insert(_) | Self::Retire(_) => 1,
            Self::Revise(..) | Self::Recycle(_) => 0,
        }
    }

    fn classify(set: &Set, owner: T, record: local::Announcement) -> Option<Self>
    where
        T: Borrow<Owner>,
    {
        let Some(key) = *owner.borrow() else {
            return Some(Self::Insert(owner));
        };
        let id = storage::key(key.inner());
        let Some(row) = set.slots.get(id) else {
            return Some(Self::Insert(owner));
        };
        let slot = row.get();
        if slot.record == delivery::Control::NewConnectionId(record) {
            return None;
        }
        Some(match slot.revision.checked_add(1) {
            Some(next) => Self::Revise(id, next),
            None if id.generation().get() == owner::MAX => Self::Retire(owner),
            None => Self::Recycle(owner),
        })
    }
}

impl Action<&mut Owner> {
    fn commit(&mut self, set: &mut Set, record: delivery::Control) {
        let owner = match self {
            Self::Revise(id, next) => {
                let Ok(row) = set.slots.occupied(*id) else {
                    unreachable!("revision")
                };
                set.lanes.replace(row, *next, record);
                return;
            }
            Self::Recycle(owner) | Self::Retire(owner) => {
                set.remove(owner);
                owner
            }
            Self::Insert(owner) => owner,
        };
        **owner = Some(storage::insert(set, record));
    }
}

enum Carrier {
    Empty,
    Vacant,
    Occupied(u32),
    Covered(Option<u32>),
}

impl Carrier {
    fn select<T>(
        &mut self,
        phase: local::Publication,
        action: Option<Action<T>>,
    ) -> Option<Action<T>> {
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
                    || matches!(self, Self::Vacant) && !matches!(action, Action::Insert(_)) =>
            {
                *self = match action {
                    Action::Insert(_) => Self::Vacant,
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

pub(in crate::conn) fn has_change(
    pending: &control::State,
    owner: Option<owner::Key<kind::MaxData>>,
    limit: VarInt,
) -> bool {
    pending
        .storage
        .entry(owner)
        .is_none_or(|row| row.record != delivery::Control::MaxData(limit))
}

pub(in crate::conn) fn admission(pending: &control::State, local: &local::State) -> Option<Count> {
    let mut carrier = Carrier::Empty;
    for (record, phase, owner) in local.iter() {
        let action = Action::classify(&pending.storage, owner, record);
        let _ = carrier.select(phase, action);
    }
    carrier.admission()
}

pub(in crate::conn) fn queue_cids(
    pending: &mut control::State,
    local: &mut local::State,
) -> Result<(), control::Admission> {
    let set = &mut pending.storage;
    let mut changes = [const { None }; conn::MAX_ACTIVE_CONNECTION_IDS];
    let mut carrier = Carrier::Empty;
    let mut fallback = None;
    for (slot, (record, phase, owner)) in changes.iter_mut().zip(local.iter_mut()) {
        let action = Action::classify(set, owner, record);
        if let Some(action) = carrier.select(phase, action) {
            let target = match phase {
                local::Publication::Awaiting => slot,
                local::Publication::Available => &mut fallback,
            };
            *target = Some((record, action));
        }
    }
    let Some(records) = carrier.admission() else {
        return Ok(());
    };
    if records != Count::EMPTY {
        set.try_reserve(records)?;
    }
    let selected = match carrier {
        Carrier::Covered(_) => &mut changes[..],
        _ => slice::from_mut(&mut fallback),
    };
    for (record, action) in selected.iter_mut().flatten() {
        action.commit(set, delivery::Control::NewConnectionId(*record));
    }
    Ok(())
}
