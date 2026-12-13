use std::{mem, time};

use crate::storage::queries::ledger::{Registry, Slot};
use dope::core::driver::result::SubmitError;
use o3::{base::Either, depot::Bounds};

use crate::{
    query::family,
    storage::{
        self,
        queries::{
            Entry, Index, index,
            state::{self, poll},
        },
    },
};

pub(super) fn try_new<'s, const N: usize>(
    store: &'s storage::Store,
    lane: Index,
) -> Result<Slot<'s, N>, Bounds> {
    let four = store
        .pending
        .try_entry(index::Branch::new(lane, family::Version::Four).ordinal())?;
    let six = store
        .pending
        .try_entry(index::Branch::new(lane, family::Version::Six).ordinal())?;
    Ok(Either::Left(([four, six], None)))
}

pub(in crate::storage::queries) fn entries<'s, const N: usize>(
    slot: &Slot<'s, N>,
) -> [Entry<'s>; 2] {
    match slot {
        Either::Left((entries, _)) => *entries,
        Either::Right(query) => query.entries(),
    }
}

fn ready<const N: usize>(
    query: &state::Query<'_, N>,
    now: time::Instant,
) -> Option<poll::Ready<N>> {
    Some(poll::Ready {
        result: query.complete(now)?,
        reason: query.reason,
        started_unix_ns: query.started_unix_ns,
        completed_at: now,
    })
}

pub(in crate::storage::queries) fn complete<const N: usize>(
    slot: &mut Slot<'_, N>,
    now: time::Instant,
) {
    if let Either::Right(query) = slot
        && let Some(done) = ready(query, now)
    {
        *slot = Either::Left((query.entries(), Some(done)));
    }
}

/// Prioritizes stream failure over a timeout of the same attempt.
pub(in crate::storage::queries) fn poll<'s, const N: usize>(
    slot: &mut Slot<'s, N>,
    now: time::Instant,
    retry: state::Retry,
    reg: &mut Registry<'s>,
) -> poll::State<N> {
    use poll::State;
    let query = match slot {
        Either::Left((_, done)) => return done.take().map_or(State::Idle, State::Complete),
        Either::Right(query) => query,
    };
    if let Some(cause) = reg.stream_failure {
        query.four.fail_stream(cause, reg);
        query.six.fail_stream(cause, reg);
    }
    let hard = query.hard_deadline;
    query.four.expire(now, hard, retry, reg);
    query.six.expire(now, hard, retry, reg);
    let Some(done) = ready(query, now) else {
        return State::Pending(query.deadline());
    };
    *slot = Either::Left((query.entries(), None));
    State::Complete(done)
}

pub(super) fn is_ready<const N: usize>(slot: &Slot<'_, N>, stopped: bool) -> bool {
    match slot {
        Either::Left((_, done)) => done.is_some(),
        Either::Right(query) => stopped && query.has_stream(),
    }
}

pub(super) fn retire<'s, const N: usize>(query: &mut state::Query<'s, N>, reg: &mut Registry<'s>) {
    query.four.retire(reg);
    query.six.retire(reg);
}

const _: () = {
    let size = mem::size_of::<Slot<'_, 1>>();
    if mem::size_of::<SubmitError>() == 1 {
        assert!(size <= 784);
    } else {
        assert!(size == 800);
    }
    assert!(mem::align_of::<Slot<'_, 1>>() == mem::align_of::<usize>());
};
