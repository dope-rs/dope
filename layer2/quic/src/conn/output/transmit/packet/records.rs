use crate::conn::output::{
    Count,
    control::encode,
    journals::{self, table},
    transmit::Admission,
};
use crate::conn::stream::state::transmit::{self, log::journal};
use crate::conn::wire::crypto::tx::stores::table::prepared::{Prepared, Selection};
use crate::proto::recovery::numbers::Space;
use crate::wire::packet::{header, kind};
use o3::depot::{array, capacity::Reason};
use std::marker::PhantomData;

pub(in crate::conn) struct Frames<'scratch, const C: usize, const S: usize> {
    pub(in crate::conn) controls: array::Vec<encode::Written, C>,
    pub(in crate::conn) streams: array::Vec<journal::Entry, S>,
    pub(in crate::conn) selected: &'scratch mut Vec<u8>,
}

impl<'scratch, const C: usize, const S: usize> Frames<'scratch, C, S> {
    pub(super) fn new(selected: &'scratch mut Vec<u8>) -> Self {
        Self {
            controls: array::Vec::new(),
            streams: array::Vec::new(),
            selected,
        }
    }

    pub(super) fn reserve<K: Space>(
        &self,
        transmit: &mut transmit::State<'_>,
        table: &mut table::Table,
        pn: header::Number,
        bytes: u64,
    ) -> Result<table::raw::Record<K>, Admission> {
        let fresh = self.selected.as_chunks::<4>().0;
        let (pending, sent) =
            journal::reserve(transmit, fresh, bytes).map_err(|error| match error {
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
        slot(table, pn, demand, pending, sent)
    }
}

pub(super) fn datagram<P>(
    table: &mut table::Table,
    pn: header::Number,
) -> Result<table::raw::Record<kind::OneRtt>, Admission<P>> {
    let demand = journals::Demand {
        controls: Count::ZERO,
        streams: Count::ZERO,
    };
    slot(table, pn, demand, 0, 0)
}

fn slot<K: Space, P>(
    table: &mut table::Table,
    pn: header::Number,
    demand: journals::Demand,
    pending: usize,
    sent: u64,
) -> Result<table::raw::Record<K>, Admission<P>> {
    let next = table
        .try_reserve(K::EPOCH, pn, demand)
        .map_err(|reason| Admission::Packet {
            space: K::EPOCH,
            number: pn,
            controls: demand.controls,
            streams: demand.streams,
            reason,
        })?;
    Ok(table::raw::Record {
        kind: PhantomData,
        pending,
        sent,
        next,
    })
}

pub(super) fn prepare(selected: Option<Selection<'_>>) -> Result<Option<Prepared<'_>>, Admission> {
    selected
        .map(Selection::try_prepare)
        .transpose()
        .map_err(|_slot| Admission::Crypto {
            needed: 1,
            reason: Reason::Full,
        })
}
