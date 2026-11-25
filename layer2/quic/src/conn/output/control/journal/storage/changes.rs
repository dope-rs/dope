use crate::conn;
use crate::conn::output::control::journal::storage::{Insert, Set};
use crate::conn::output::control::{kind, owner, revision};
use crate::conn::output::{control, delivery};
use crate::conn::wire::path::local;
use o3::depot;
use o3::depot::arena::slab::key::Generation;
use o3::depot::index::Initialized;
use o3::depot::{capacity::Count, queue::links};

struct Change<'a> {
    owner: &'a mut Option<owner::Key<kind::NewCid>>,
    record: local::Announcement,
    action: Action,
}

#[derive(Clone, Copy)]
enum Action {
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
    fn admission(&self) -> u32 {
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
                // SAFETY: classification retains this exact occupied slot and next revision;
                // both callers retain the original journal and distinct owner loans.
                let live = unsafe {
                    depot::raw::Proof::<(_, _), Initialized<Kind>>::new(((&mut *set, ()), index))
                };
                let (mut slot, ()) = Set::project(live);
                slot.slot.get_mut().revision = next;
                slot.replace(record);
                return;
            }
            Self::Recycle(index) | Self::Retire(index) => {
                // SAFETY: the classified action retains this journal's occupied member.
                let live = unsafe {
                    depot::raw::Proof::<(_, _), Initialized<Kind>>::new(((&mut *set, ()), index))
                };
                let (slot, ()) = Set::project(live);
                slot.remove();
            }
            Self::Insert => {}
        }
        *owner = Some(Insert { set, record }.commit().owner());
    }

    fn classify<Kind>(
        set: &Set,
        owner: Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Option<Self> {
        let Some(owner) = owner else {
            return Some(Self::Insert);
        };
        let Some((key, slot)) = set.slots.entries().entry(owner.inner().index()) else {
            return Some(Self::Insert);
        };
        if key.parts() != owner.inner() {
            return Some(Self::Insert);
        }
        if slot.value.record == record {
            return None;
        }
        // SAFETY: the successful occupied lookup excludes the compact sentinel.
        let index = unsafe { depot::raw::Word::from_offset(key.index() as usize) };
        let action = match slot.revision.checked_add(1) {
            Some(next) => Action::Revise { index, next },
            None if key.generation().get() == owner::MAX => Action::Retire(index),
            None => Action::Recycle(index),
        };
        Some(action)
    }
}

impl Set {
    pub(in crate::conn::output::control) fn try_queue<Kind>(
        &mut self,
        owner: &mut Option<owner::Key<Kind>>,
        record: delivery::Control,
    ) -> Result<(), control::Admission> {
        let Some(action) = Action::classify(self, *owner, record) else {
            return Ok(());
        };
        self.try_reserve(Count::new(action.admission()))?;
        action.commit(self, record, owner);
        Ok(())
    }
}

impl control::Pending {
    pub(in crate::conn) fn cid_admission(&self, local: &local::State) -> Option<Count> {
        let mut carrier = Carrier::Empty;
        for (record, phase, owner) in local.announcements() {
            let action = Action::classify(
                &self.storage,
                owner,
                delivery::Control::NewConnectionId(record),
            );
            let _ = carrier.select(phase, action);
        }
        carrier.admission()
    }

    pub(in crate::conn) fn try_queue_cids(
        &mut self,
        local: &mut local::State,
    ) -> Result<(), control::Admission> {
        let mut changes = [const { None }; conn::MAX_ACTIVE_CONNECTION_IDS];
        let mut carrier = Carrier::Empty;
        let mut fallback = None;
        for (slot, (record, phase, owner)) in changes.iter_mut().zip(local.announcements_mut()) {
            let action = Action::classify(
                &self.storage,
                *owner,
                delivery::Control::NewConnectionId(record),
            );
            if let Some(action) = carrier.select(phase, action) {
                let destination = match phase {
                    local::Publication::Awaiting => slot,
                    local::Publication::Available => &mut fallback,
                };
                *destination = Some(Change {
                    owner,
                    record,
                    action,
                });
            }
        }
        let Some(records) = carrier.admission() else {
            return Ok(());
        };
        self.storage.try_reserve(records)?;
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
                &mut self.storage,
                delivery::Control::NewConnectionId(*record),
                owner,
            );
        }
        Ok(())
    }
}
