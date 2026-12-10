use crate::conn::stream::{Row, resident::Key, state};
use crate::wire::stream;
use o3::base::num::bounded;

use state::resident::{node, table};

pub(in crate::conn) enum Hold {
    Added,
    Pending,
}

pub(in crate::conn) struct Held<'a, const SEND: bool> {
    entry: Row<'a>,
}

#[repr(transparent)]
pub(in crate::conn) struct State<'a, const SEND: bool> {
    table: &'a mut table::Table,
}

impl<'a, const SEND: bool> State<'a, SEND> {
    pub(in crate::conn) fn new(table: &'a mut table::Table) -> Self {
        Self { table }
    }

    pub(in crate::conn) fn hold(self, key: Key, id: stream::Id) -> Option<(Hold, Held<'a, SEND>)> {
        let entry = self
            .table
            .core
            .exact(key.0, bounded::U64::mask(id.get()))
            .ok()?;
        Held::hold(entry)
    }

    pub(in crate::conn::stream) fn hold_id(self, id: stream::Id) -> Option<(Hold, Held<'a, SEND>)> {
        Held::hold(self.table.row(id)?)
    }

    pub(in crate::conn) fn held(self, key: Key, id: stream::Id) -> Option<Held<'a, SEND>> {
        let entry = self
            .table
            .core
            .exact(key.0, bounded::U64::mask(id.get()))
            .ok()?;
        Held::from_row(entry)
    }
}

impl<'a, const SEND: bool> Held<'a, SEND> {
    fn hold(mut entry: Row<'a>) -> Option<(Hold, Self)> {
        let word = entry.get_mut().word_mut::<SEND>();
        if *word & node::SLOT_MASK >= node::SLOT_CLAIMED {
            return None;
        }
        let hold = if *word & node::EVENT != 0 {
            Hold::Pending
        } else {
            *word |= node::EVENT;
            Hold::Added
        };
        Some((hold, Self { entry }))
    }

    fn from_row(entry: Row<'a>) -> Option<Self> {
        entry.get().has_event::<SEND>().then_some(Self { entry })
    }

    pub(in crate::conn::stream) fn key(&self) -> Key {
        Key(self.entry.key())
    }

    pub(in crate::conn) fn release(mut self) {
        *self.entry.get_mut().word_mut::<SEND>() &= !node::EVENT;
        table::retire_idle(self.entry);
    }
}

const _: () = assert!(std::mem::size_of::<State<'static, true>>() == std::mem::size_of::<usize>());
