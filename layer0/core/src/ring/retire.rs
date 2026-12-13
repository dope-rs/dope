use std::task::Poll;

use dope_sys::{
    engine::Retirement,
    io::reactor::{
        event::{Reclaimed, Report},
        submit::Target,
    },
    table::{closed::File, reclaim::Kind},
};

use crate::{
    io::fd::domain::retire::{Close, Pending, Retire, View},
    ring::Engine,
};

pub(crate) fn submit<'d>(
    engine: &mut Engine,
    pending: Pending<'d>,
    view: View<'d>,
    report: &mut impl Report<Event = crate::Reported>,
) -> Result<Poll<()>, crate::Reject> {
    let (slot, item) = pending.into_parts();
    let slot = Target::from_le(slot.into_le24());
    let result = engine.tuning.retire(&mut engine.ring, slot, &item)?;
    Ok(result.map(|state| settle(view, item, state, report)))
}

fn settle<'d>(
    view: View<'d>,
    item: Kind<Close<'d>, Retire<'d>>,
    state: impl Into<Retirement>,
    report: &mut impl Report<Event = crate::Reported>,
) {
    match (state.into(), item) {
        (Retirement::Submitted, item) => view.submitted(item),
        (Retirement::Closed(error), Kind::Retire(retire)) => {
            let slot = view.commit(retire);
            if let Some(errno) = error {
                report.report(Reclaimed::Close {
                    slot,
                    file: File::Closed(Err(errno)),
                    reactor: Ok(()),
                });
            }
        }
        (Retirement::Closed(_), Kind::Close(_)) => unreachable!("retirement"),
    }
}

pub(crate) fn drain<'d>(
    engine: &mut Engine,
    view: View<'d>,
    mut pending: Option<Pending<'d>>,
    report: &mut impl Report<Event = crate::Reported>,
) -> Result<(), crate::Reject> {
    while let Some(entry) = pending {
        if submit(engine, entry, view, report)?.is_pending() {
            break;
        }
        pending = view.pending();
    }
    Ok(())
}
