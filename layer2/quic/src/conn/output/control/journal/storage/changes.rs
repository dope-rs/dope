use crate::conn::output::control::{journal::storage::sealed, kind, owner};
use crate::conn::output::{control, delivery};
use crate::conn::wire::path::local;
use crate::wire::varint::VarInt;
use o3::depot::capacity::Count;
use sealed::Action;

pub(super) enum Carrier {
    Empty,
    Vacant,
    Occupied(u32),
    Covered(Option<u32>),
}

impl Carrier {
    pub(super) fn select(
        &mut self,
        phase: local::Publication,
        action: Option<Action>,
    ) -> Option<Action> {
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

    pub(super) fn admission(&self) -> Option<Count> {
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
    pending: &mut control::State,
    local: &mut local::State,
) -> Result<(), control::Admission> {
    sealed::queue_cids(&mut pending.storage, local)
}
