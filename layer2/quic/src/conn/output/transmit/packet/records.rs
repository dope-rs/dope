use crate::conn::output::{
    Count,
    control::encode,
    journals::{self, table},
    transmit::Admission,
};
use crate::conn::stream::state::transmit::{self, log::journal};
use crate::conn::wire::crypto::tx::stores::table::prepared::{Prepared, Selection};
use crate::proto::recovery::numbers::Space;
use crate::wire::packet::header;
use o3::{
    base::Either,
    depot::{array, capacity::Reason},
};

pub(in crate::conn) struct Frames<'scratch, const C: usize, const S: usize> {
    pub(in crate::conn) controls: array::Vec<encode::Written, C>,
    pub(in crate::conn) streams: array::Vec<journal::Entry, S>,
    pub(in crate::conn) selected: &'scratch mut Vec<u8>,
}

impl<'scratch, const C: usize, const S: usize> Frames<'scratch, C, S> {
    pub(super) fn new(selected: &'scratch mut Vec<u8>) -> Self {
        if S != 0 {
            selected.clear();
        }
        Self {
            controls: array::Vec::new(),
            streams: array::Vec::new(),
            selected,
        }
    }

    pub(super) fn reserve<'table, K: Space>(
        &self,
        transmit: &mut transmit::State<'_>,
        entry: Either<table::Vacant<'table, K>, &'table mut table::Table>,
        pn: header::Number,
        bytes: u64,
    ) -> Result<(table::Record<'table, K>, (usize, u64)), Admission> {
        let vacant = || match entry {
            Either::Left(entry) => Ok(entry),
            Either::Right(table) => table.vacant::<K>(pn, 0),
        };
        if C == 0 && S == 0 {
            let next = vacant().and_then(table::Vacant::try_packet);
            return slot(next, pn, journals::Demand::ZERO).map(|record| (record, (0, 0)));
        }
        let fresh = self.selected.as_chunks::<4>().0;
        let totals = journal::reserve(transmit, fresh, bytes).map_err(|error| match error {
            journal::ReserveError::Capacity { reason, records } => {
                Admission::Stream { records, reason }
            }
            journal::ReserveError::Credit {
                sent,
                additional: added,
            } => Admission::StreamCredit {
                sent,
                additional: added,
            },
        })?;
        let demand = journals::Demand {
            controls: Count::new(self.controls.extent()),
            streams: Count::streams(self.streams.extent(), fresh),
        };
        let record = slot(
            vacant().and_then(|entry| entry.try_reserve(demand)),
            pn,
            demand,
        )?;
        Ok((record, totals))
    }
}

pub(super) fn packet<K: Space, P>(
    entry: table::Vacant<'_, K>,
    pn: header::Number,
) -> Result<table::Record<'_, K>, Admission<P>> {
    slot(entry.try_packet(), pn, journals::Demand::ZERO)
}

fn slot<K: Space, P>(
    next: Result<table::Record<'_, K>, Reason>,
    pn: header::Number,
    demand: journals::Demand,
) -> Result<table::Record<'_, K>, Admission<P>> {
    next.map_err(|reason| Admission::Packet {
        space: K::EPOCH,
        number: pn,
        controls: demand.controls,
        streams: demand.streams,
        reason,
    })
}

pub(super) fn prepare(selected: Option<Selection<'_>>) -> Result<Option<Prepared<'_>>, Admission> {
    selected
        .map(Selection::try_prepare)
        .transpose()
        .map_err(|reason| Admission::Crypto { needed: 1, reason })
}
