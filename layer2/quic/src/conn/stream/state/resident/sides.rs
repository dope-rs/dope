use crate::{
    conn::stream::{
        Row,
        resident::{Key, MAX_GENERATION, slot},
        state,
    },
    wire::stream,
};
use o3::depot::capacity::Full;
use o3::depot::map::{self, keyed::spool::sparse};
use state::resident::{events, node, table};

pub(in crate::conn) enum Entry<'a, const SEND: bool> {
    Occupied(Side<'a, SEND, false>, u32),
    Vacant(Side<'a, SEND, true>),
    Unavailable,
}

impl<const SEND: bool> Entry<'_, SEND> {
    pub(in crate::conn) fn key(&self) -> Option<Key> {
        match self {
            Self::Occupied(entry, _) => Some(entry.key()),
            Self::Vacant(entry) => Some(entry.key()),
            Self::Unavailable => None,
        }
    }
}

pub(in crate::conn) struct Side<'a, const SEND: bool, const CLAIMED: bool> {
    entry: Row<'a>,
}

impl<'a, const SEND: bool> Side<'a, SEND, true> {
    pub(in crate::conn) fn bind<S>(mut self, slot: slot::Handle<S>) -> Side<'a, SEND, false> {
        let word = self.entry.get_mut().word_mut::<SEND>();
        *word = *word & node::EVENT | slot.index();
        Side { entry: self.entry }
    }
}

impl Side<'_, false, false> {
    pub(in crate::conn::stream) fn hold(&mut self) -> (events::Hold, Key) {
        let key = self.key();
        (events::Hold::new(&mut self.entry.get_mut().receive), key)
    }

    pub(in crate::conn::stream) fn refund(&mut self) {
        self.entry.get_mut().receive &= !node::EVENT;
    }
}

impl<const SEND: bool, const CLAIMED: bool> Side<'_, SEND, CLAIMED> {
    fn key(&self) -> Key {
        Key(self.entry.key())
    }

    pub(in crate::conn) fn release(mut self) {
        let word = self.entry.get_mut().word_mut::<SEND>();
        *word = *word & node::EVENT | node::SLOT_NONE;
        table::retire_idle(self.entry);
    }
}

#[repr(transparent)]
pub(in crate::conn) struct State<'a, const SEND: bool> {
    table: &'a mut table::Table,
}

impl<'a, const SEND: bool> State<'a, SEND> {
    pub(in crate::conn) fn new(table: &'a mut table::Table) -> Self {
        Self { table }
    }

    pub(in crate::conn) fn bound(self, id: stream::Id) -> Option<(Side<'a, SEND, false>, u32)> {
        let entry = self.table.row(id)?;
        let slot = entry.get().slot::<SEND>()?;
        Some((Side { entry }, slot))
    }

    pub(in crate::conn) fn find(self, id: stream::Id, slot: u32) -> Option<Side<'a, SEND, false>> {
        let entry = self.table.row(id)?;
        (entry.get().word::<SEND>() & node::SLOT_MASK == slot).then_some(Side { entry })
    }
}

impl<'a> State<'a, false> {
    pub(in crate::conn::stream) fn prepared(
        self,
        id: stream::Id,
        key: Option<Key>,
    ) -> Option<(Side<'a, false, false>, u32)> {
        let Some(key) = key else {
            return self.bound(id);
        };
        let (entry, slot) = self.table.recv_row(key, id)?;
        Some((Side { entry }, slot))
    }
}

type Lookup<'a> =
    Result<map::Entry<Row<'a>, sparse::Vacant<'a, node::Node, table::Hash, MAX_GENERATION>>, Full>;

pub(in crate::conn) trait Claim<'a>: Sized {
    fn entry(self, id: stream::Id) -> Lookup<'a>;

    fn claim<const SEND: bool>(self, id: stream::Id) -> Entry<'a, SEND> {
        let mut entry = match self.entry(id) {
            Ok(map::Entry::Occupied(entry)) => entry,
            Ok(map::Entry::Vacant(entry)) => entry.insert(node::Node::new()),
            Err(Full) => return Entry::Unavailable,
        };
        let word = entry.get_mut().word_mut::<SEND>();
        match *word & node::SLOT_MASK {
            node::SLOT_NONE => {
                *word = *word & node::EVENT | node::SLOT_CLAIMED;
                Entry::Vacant(Side { entry })
            }
            node::SLOT_CLAIMED => Entry::Unavailable,
            slot => Entry::Occupied(Side { entry }, slot),
        }
    }
}

impl<'a> Claim<'a> for &'a mut table::Table {
    fn entry(self, id: stream::Id) -> Lookup<'a> {
        self.core.entry(id.bounded())
    }
}

impl<'a> Claim<'a> for Row<'a> {
    fn entry(self, _: stream::Id) -> Lookup<'a> {
        Ok(map::Entry::Occupied(self))
    }
}

impl<'a> Claim<'a> for Lookup<'a> {
    fn entry(self, _: stream::Id) -> Lookup<'a> {
        self
    }
}

pub(in crate::conn::stream) enum RecvRelease {
    Detached,
    Unmatched,
}

pub(in crate::conn::stream) fn release_recv(
    mut entry: Row<'_>,
    slot: u32,
    cancel: bool,
) -> RecvRelease {
    let word = entry.get_mut().word_mut::<false>();
    let owned = *word & node::SLOT_MASK == slot;
    let next = if cancel { *word & !node::EVENT } else { *word };
    if !owned {
        if next != *word {
            *word = next;
            table::retire_idle(entry);
        }
        return RecvRelease::Unmatched;
    }
    *word = next | node::SLOT_NONE;
    table::retire_idle(entry);
    RecvRelease::Detached
}

const _: () = assert!(std::mem::size_of::<State<'static, true>>() == std::mem::size_of::<usize>());

const _: () = {
    assert!(std::mem::size_of::<Side<'static, false, true>>() <= 3 * std::mem::size_of::<usize>());
};
