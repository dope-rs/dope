use o3::{
    base::{Either, cell::region},
    depot::array::Vacancy,
};

use crate::storage::queries::{
    Selected,
    ledger::{Registry, Slot, slot},
};

pub(in crate::storage::queries) fn write<'a, 's, 'd, const LANES: usize, const N: usize>(
    lane: &'a Selected<'_, 's, 'd, LANES, N>,
    token: &'a mut region::Token<region::Identity<'d, 1>>,
) -> (&'a mut Slot<'s, N>, &'a mut Registry<'s>) {
    let ledger = lane.queries.get_mut(token);
    let slot = Vacancy::from_entry(&lane.removed).get_mut(&mut ledger.slots);
    (slot, &mut ledger.reg)
}

pub(in crate::storage::queries) fn is_ready<'d, const LANES: usize, const N: usize>(
    lane: &Selected<'_, '_, 'd, LANES, N>,
    token: &region::Token<region::Identity<'d, 1>>,
) -> bool {
    let ledger = token.borrow(&lane.queries.inner);
    let slot = Vacancy::from_entry(&lane.removed).get(&ledger.slots);
    slot::is_ready(slot, ledger.reg.stream_failure.is_some())
}

pub(in crate::storage::queries) fn retire<'d, const LANES: usize, const N: usize>(
    lane: &Selected<'_, '_, 'd, LANES, N>,
    token: &mut region::Token<region::Identity<'d, 1>>,
) {
    let (slot, reg) = write(lane, token);
    match slot {
        Either::Left((_, done)) => *done = None,
        Either::Right(query) => {
            slot::retire(query, reg);
            *slot = Either::Left((query.entries(), None));
        }
    }
}
