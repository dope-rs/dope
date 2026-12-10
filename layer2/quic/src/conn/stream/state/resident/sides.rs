use crate::{
    conn::stream::{
        Row,
        resident::{Key, MAX_GENERATION, slot},
        state,
    },
    wire::stream,
};
use o3::{
    base::num::bounded,
    depot::map::{self, resident},
};
use state::resident::{hash::Hash, node, table};

pub(in crate::conn) enum Entry<'a, const SEND: bool> {
    Occupied(Occupied),
    Vacant(Side<'a, SEND, true>),
    Unavailable,
}

impl<const SEND: bool> Entry<'_, SEND> {
    pub(in crate::conn) fn key(&self) -> Option<Key> {
        match self {
            Self::Occupied(entry) => Some(entry.key()),
            Self::Vacant(entry) => Some(entry.key()),
            Self::Unavailable => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::conn) struct Occupied {
    key: Key,
    slot: u32,
}

impl Occupied {
    pub(in crate::conn) const fn key(self) -> Key {
        self.key
    }

    pub(in crate::conn) const fn slot(self) -> u32 {
        self.slot
    }
}

pub(in crate::conn) struct Side<'a, const SEND: bool, const CLAIMED: bool> {
    entry: Row<'a>,
}

impl<const SEND: bool> Side<'_, SEND, true> {
    pub(in crate::conn) fn key(&self) -> Key {
        Key(self.entry.key())
    }

    pub(in crate::conn) fn bind<S>(mut self, slot: slot::Handle<S>) {
        let word = self.entry.get_mut().word_mut::<SEND>();
        *word = *word & node::EVENT | slot.index();
    }
}

impl<const SEND: bool, const CLAIMED: bool> Side<'_, SEND, CLAIMED> {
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

type Lookup<'a> =
    map::Entry<Row<'a>, Option<resident::Vacant<'a, node::Node, Hash, MAX_GENERATION>>>;

pub(in crate::conn) trait Claim<'a>: Sized {
    fn entry(self, id: stream::Id) -> Lookup<'a>;

    fn claim<const SEND: bool>(self, id: stream::Id) -> Entry<'a, SEND> {
        let mut entry = match self.entry(id) {
            map::Entry::Occupied(entry) => entry,
            map::Entry::Vacant(Some(entry)) => entry.insert(node::Node::new()),
            map::Entry::Vacant(None) => return Entry::Unavailable,
        };
        let word = entry.get_mut().word_mut::<SEND>();
        match *word & node::SLOT_MASK {
            node::SLOT_NONE => {
                *word = *word & node::EVENT | node::SLOT_CLAIMED;
                Entry::Vacant(Side { entry })
            }
            node::SLOT_CLAIMED => Entry::Unavailable,
            slot => Entry::Occupied(Occupied {
                key: Key(entry.key()),
                slot,
            }),
        }
    }
}

impl<'a> Claim<'a> for &'a mut table::Table {
    fn entry(self, id: stream::Id) -> Lookup<'a> {
        self.core.entry(bounded::U64::mask(id.get()))
    }
}

impl<'a> Claim<'a> for Row<'a> {
    fn entry(self, _: stream::Id) -> Lookup<'a> {
        map::Entry::Occupied(self)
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

pub(in crate::conn::stream) fn release_recv<const CANCEL: bool>(
    mut entry: Row<'_>,
    slot: u32,
    cancel: bool,
) -> RecvRelease {
    let word = entry.get_mut().word_mut::<false>();
    let owned = *word & node::SLOT_MASK == slot;
    let next = if CANCEL && cancel {
        *word & !node::EVENT
    } else {
        *word
    };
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
    assert!(std::mem::size_of::<Occupied>() == 2 * std::mem::size_of::<usize>());
    assert!(std::mem::size_of::<Side<'static, false, true>>() <= 3 * std::mem::size_of::<usize>());
};
