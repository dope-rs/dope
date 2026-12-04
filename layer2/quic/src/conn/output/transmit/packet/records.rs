use crate::conn::output::{
    Count,
    control::encode,
    journals::{self, table},
    transmit::Admission,
};
use crate::conn::stream::state::transmit::{self, log::journal};
use crate::conn::wire::crypto::tx::stores::{
    self,
    table::prepared::{Prepared, Selection},
};
use crate::{conn, stream, wire::packet::header};
use o3::depot::{array, capacity::Reason};
use std::{num::NonZero, time};

pub(super) struct Record {
    pending: usize,
    sent: u64,
    next: NonZero<usize>,
}

impl Record {
    pub(super) fn reserve<const C: usize, const S: usize>(
        transmit: &mut transmit::State<'_>,
        table: &mut table::Table,
        epoch: conn::Epoch,
        pn: header::Number,
        controls: &array::Vec<encode::Written, C>,
        streams: &array::Vec<journal::Entry, S>,
        fresh: &[[u8; 4]],
        bytes: u64,
    ) -> Result<Self, Admission> {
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
            controls: Count::new(controls.extent()),
            streams: Count::streams(streams.extent(), fresh),
        };
        let next = Self::slot(table, epoch, pn, demand)?;
        Ok(Self {
            pending,
            sent,
            next,
        })
    }

    pub(super) fn datagram<P>(
        table: &mut table::Table,
        pn: header::Number,
    ) -> Result<Self, Admission<P>> {
        let demand = journals::Demand {
            controls: Count::ZERO,
            streams: Count::ZERO,
        };
        let next = Self::slot(table, conn::Epoch::Application, pn, demand)?;
        Ok(Self {
            pending: 0,
            sent: 0,
            next,
        })
    }

    fn slot<P>(
        table: &mut table::Table,
        epoch: conn::Epoch,
        pn: header::Number,
        demand: journals::Demand,
    ) -> Result<NonZero<usize>, Admission<P>> {
        table
            .try_reserve(epoch, pn, demand)
            .map_err(|reason| Admission::Packet {
                space: epoch,
                number: pn,
                controls: demand.controls,
                streams: demand.streams,
                reason,
            })
    }

    pub(super) unsafe fn commit<
        const DOMAIN: u8,
        B: stream::Recv,
        const TRACKED: usize,
        const C: usize,
        const S: usize,
    >(
        self,
        conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
        controls: &mut array::Vec<encode::Written, C>,
        streams: &mut array::Vec<journal::Entry, S>,
        epoch: conn::Epoch,
        pn: header::Number,
        tx: journals::Transmission,
        now: time::Instant,
        bytes: u16,
        crypto: Option<stores::Key>,
    ) {
        // SAFETY: the same packet keeps its frozen selections and original admitted byte count.
        unsafe {
            table::raw::record(
                conn,
                controls,
                streams,
                self.pending,
                self.sent,
                epoch,
                pn,
                self.next,
                tx,
                now,
                bytes,
                crypto,
            )
        };
    }
}

pub(super) fn prepare(selected: Option<Selection<'_>>) -> Result<Option<Prepared<'_>>, Admission> {
    selected
        .map(Selection::try_prepare)
        .transpose()
        .map_err(|_| Admission::Crypto {
            needed: 1,
            reason: Reason::Full,
        })
}
