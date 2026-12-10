use crate::runtime::mux;
use o3::{
    alloc::{self, VecExt as _},
    depot::{
        self, capacity,
        queue::{indexed::planes, links},
    },
    mem,
};
use std::ops::{Deref, DerefMut};

type Node<T> = planes::Node<mem::raw::Storage<T, Epoch>, { mux::QUEUE_PLANES }>;
type Queues = [links::raw::Chain<u32>; mux::FREE_QUEUE];

pub(crate) struct Epoch(u32);

impl Epoch {
    pub(crate) fn get(&self) -> u32 {
        self.0
    }

    pub(crate) fn matches(&self, epoch: u32) -> bool {
        self.0 == epoch
    }

    pub(super) fn is_reusable(&self) -> bool {
        self.0 != u32::MAX
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Front(Option<links::Index>);

pub(crate) struct Rows<T> {
    issued: Vec<Node<T>>,
    queues: Queues,
    free: links::raw::Chain,
}

impl<T> Rows<T> {
    pub(super) fn try_new(
        slots: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            issued: Vec::try_new(slots.get())?,
            queues: [const { links::raw::Chain::new() }; mux::FREE_QUEUE],
            free: links::raw::Chain::new(),
        })
    }

    pub(crate) fn front(&self) -> Option<Front> {
        if self.issued.len() < self.issued.capacity() {
            Some(Front(None))
        } else {
            self.free.first().map(|index| Front(Some(index)))
        }
    }

    pub(crate) fn state(&self) -> &Queues {
        &self.queues
    }

    // SAFETY: the opening retains this registry's exact front through issuance.
    pub(in crate::conn::wire::path::local::routes) unsafe fn issue(
        &mut self,
        front: Front,
    ) -> (links::Index, &mut mem::raw::Storage<T, Epoch>) {
        if let Some(index) = front.0 {
            unsafe { depot::raw::Hooks::<{ mux::FREE_QUEUE }>::chain_pop(self, &self.free, index) };
            let storage = &mut unsafe { self.issued.get_unchecked_mut(index.get()) }.value;
            let epoch = storage.metadata_mut();
            epoch.0 = epoch.0.wrapping_add(1);
            (index, storage)
        } else {
            let issued = &mut self.issued;
            // SAFETY: the unissued front is below the fixed allocation and MAX_CONNECTIONS.
            let index =
                unsafe { <links::Index as depot::raw::Compact>::from_raw(issued.len() as u32) };
            unsafe { alloc::raw::Vacant::new(issued) }
                .insert(planes::Node::new(index, mem::raw::Storage::new(Epoch(0))));
            (
                index,
                &mut unsafe { issued.get_unchecked_mut(index.get()) }.value,
            )
        }
    }

    // SAFETY: rejection and retirement each return an issued row exactly once.
    pub(in crate::conn::wire::path::local::routes) unsafe fn release(&self, index: links::Index) {
        let storage = &unsafe { self.issued.get_unchecked(index.get()) }.value;
        if storage.metadata().is_reusable() {
            unsafe {
                depot::raw::Hooks::<{ mux::FREE_QUEUE }>::chain_push(self, &self.free, index)
            };
        }
    }
}

unsafe impl<T, const PLANE: usize> depot::raw::Hooks<PLANE> for Rows<T> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        const { assert!(PLANE < mux::QUEUE_PLANES) };
        &unsafe { self.issued.get_unchecked(index.get()) }.hooks[PLANE]
    }
}

impl<T> Deref for Rows<T> {
    type Target = [Node<T>];

    fn deref(&self) -> &Self::Target {
        &self.issued
    }
}

impl<T> DerefMut for Rows<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.issued
    }
}
