use std::{marker, mem, num::NonZero};

use o3::alloc::{self, VecExt as _};
use slot::{Capacity, Free, Handle, Index, Node, Occupied, Reusable};

use crate::conn::stream::resident::slot;

pub(in crate::conn) struct Table<Side, Value, Auxiliary> {
    pub(in crate::conn::stream::resident::slot) nodes: Vec<Node<Side, Value, Auxiliary>>,
    pub(in crate::conn::stream::resident::slot) free: Option<Free>,
    pub(in crate::conn::stream::resident::slot) available: u32,
    side: marker::PhantomData<fn() -> Side>,
}

impl<Side, Value: Reusable, Auxiliary: Default> Table<Side, Value, Auxiliary> {
    pub(in crate::conn) fn try_new(capacity: Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            nodes: Vec::try_new(capacity.0 as usize)?,
            free: None,
            available: capacity.0,
            side: marker::PhantomData,
        })
    }

    pub(in crate::conn) fn bind(
        &mut self,
        handle: Handle<Side>,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary>> {
        let index = handle.position;
        let node = self.nodes.get(index.get())?;
        if node.generation != handle.generation || node.vacancy.is_free() {
            return None;
        }
        Some(Occupied::new(self, index))
    }

    pub(in crate::conn::stream::resident::slot) fn bind_at(
        &mut self,
        raw: u32,
    ) -> Option<Occupied<'_, Side, Value, Auxiliary>> {
        let node = self.nodes.get(raw as usize)?;
        if node.vacancy.is_free() {
            return None;
        }
        Some(Occupied::new(
            self,
            Index::from(NonZero::<u32>::MIN.saturating_add(raw)),
        ))
    }
}

const _: () = {
    assert!(mem::size_of::<Table<(), (), ()>>() == 4 * mem::size_of::<usize>());
    assert!(mem::align_of::<Table<(), (), ()>>() == mem::align_of::<usize>());
};
