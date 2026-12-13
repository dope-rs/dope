use crate::conn::{
    self,
    wire::crypto::tx::{
        self, Crypto, bytes, limit,
        stores::{
            Flight, Key,
            table::{FLIGHT, READY, Route, Rows, route},
        },
    },
};
use o3::{
    base::num::Generation,
    depot::{capacity::Reason, map::keyed},
};
use std::num::NonZero;

type Row<'tx> = keyed::Dispatch<'tx, Crypto, Generation, Flight, Route, 2, 1>;
type Slot<'tx> = keyed::Reservation<'tx, Crypto, Generation, Flight, Route, 2, 1>;
type Split<'tx> = keyed::Split<'tx, Crypto, Generation, Flight, Route, 2>;

pub(in crate::conn) struct Selection<'tx> {
    pub(in crate::conn::wire::crypto::tx) bytes: &'tx mut bytes::Store,
    pub(in crate::conn::wire::crypto::tx) record: Crypto,
    source: Source<'tx>,
}

enum Source<'tx> {
    Fresh(&'tx mut Rows, Route),
    Ready(Row<'tx>, Option<Crypto>),
    Probe(Row<'tx>, NonZero<u16>),
}

#[must_use]
pub(in crate::conn) struct Prepared<'tx>(Action<'tx>);

enum Action<'tx> {
    Fresh(Slot<'tx>, &'tx mut bytes::Store, Route, Crypto),
    Ready(Row<'tx>, Crypto),
    Split(Split<'tx>, Crypto, Crypto),
    Probe(Row<'tx>, NonZero<u16>),
}

impl<'tx> Selection<'tx> {
    pub(in crate::conn::wire::crypto::tx) fn select<const PROBE: bool>(
        tx: &'tx mut tx::Tx,
        epoch: conn::Epoch,
        room: usize,
    ) -> Option<Self> {
        let bytes = &mut tx.bytes;
        let rows = &mut tx.deliveries.rows;
        let route = route(epoch);
        if PROBE {
            let row = rows.probe_mut(route)?;
            let record = *row.view().get();
            let count = NonZero::new(record.carriers.wrapping_add(1))?;
            if record.len() > limit(room, record.offset()) {
                return None;
            }
            return Some(Self {
                bytes,
                record,
                source: Source::Probe(row, count),
            });
        }
        let picked = rows.end_mut::<false>(route, READY);
        let range = match &picked {
            Ok(row) => *row.view().get(),
            Err(_) => bytes.peek_unsent(epoch)?,
        };
        let (record, rest) = range.split(limit(room, range.offset()))?;
        Some(Self {
            bytes,
            record,
            source: match picked {
                Ok(row) => Source::Ready(row, rest),
                Err(rows) => Source::Fresh(rows, route),
            },
        })
    }

    pub(in crate::conn) fn try_prepare(self) -> Result<Prepared<'tx>, Reason> {
        let action = match self.source {
            Source::Probe(row, count) => Action::Probe(row, count),
            Source::Ready(row, None) => Action::Ready(row, self.record),
            Source::Ready(row, Some(rest)) => {
                let Ok(pair) = row.split() else {
                    return Err(Reason::Full);
                };
                Action::Split(pair, self.record, rest)
            }
            Source::Fresh(rows, route) => {
                let slot = rows.vacant(route).ok_or(Reason::Full)?;
                Action::Fresh(slot, self.bytes, route, self.record)
            }
        };
        Ok(Prepared(action))
    }
}

impl Prepared<'_> {
    pub(in crate::conn) fn commit(self) -> Key {
        let row = match self.0 {
            Action::Fresh(slot, bytes, route, record) => {
                let row = slot.insert(record, Some(FLIGHT));
                bytes.advance(route, record);
                row
            }
            Action::Ready(row, record) => transmit(row, record),
            Action::Split(pair, record, rest) => transmit(pair.insert(rest, READY).0, record),
            Action::Probe(mut row, count) => {
                row.advance();
                row.get_mut().carriers = count.get();
                row
            }
        };
        let view = row.view();
        Key(NonZero::<u64>::from(view.index().position())
            | (u64::from(view.key().generation().get()) << 16))
    }
}

fn transmit(mut row: Row<'_>, record: Crypto) -> Row<'_> {
    row.transfer(FLIGHT);
    *row.get_mut() = record;
    row
}
