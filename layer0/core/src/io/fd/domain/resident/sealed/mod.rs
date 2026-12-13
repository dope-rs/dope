use crate::{
    driver::{
        route,
        route::{indices::SlotIndex, table},
    },
    io::fd::{
        domain::{
            Index,
            resident::{
                Counter, EXHAUSTED_MASK, Entry, LIFECYCLE_MASK, LIFECYCLE_SHIFT, Phase, STATE_MASK,
                TARGET_WORDS,
            },
        },
        states,
    },
};
use o3::{
    alloc::{self, array},
    base::marker::ThreadBound,
    depot::capacity::Count,
};
use std::cell;

mod words;
pub(super) use words::Words;

#[derive(Default)]
#[repr(C)]
struct Row {
    pair: [cell::Cell<u64>; TARGET_WORDS],
    generation: cell::Cell<u64>,
}

const _: () = {
    assert!(std::mem::offset_of!(Row, generation) == TARGET_WORDS * size_of::<u64>());
    assert!(size_of::<Row>() == (TARGET_WORDS + 1) * size_of::<u64>());
};

impl Row {
    fn entry(&self, thread: ThreadBound) -> Entry<'_> {
        Entry {
            words: Words::new(&self.pair, thread),
            generation: Counter {
                word: &self.generation,
            },
        }
    }
}

pub(in crate::io::fd::domain) struct Rows {
    storage: array::raw::Block<Row, Count>,
    thread: ThreadBound,
}

impl Rows {
    pub(super) fn try_new(capacity: table::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            storage: array::raw::Block::try_new(capacity.count(), ())?.defaults(),
            thread: ThreadBound::NEW,
        })
    }

    pub(in crate::io::fd::domain) fn get(&self, index: SlotIndex) -> Option<Entry<'_>> {
        Some(self.storage.get(index.raw() as usize)?.entry(self.thread))
    }

    pub(in crate::io::fd::domain) fn at(&self, index: impl Into<Index>) -> Entry<'_> {
        self.storage[index.into().0.raw() as usize].entry(self.thread)
    }

    pub(in crate::io::fd::domain) fn has_retiring(&self, accept: table::Capacity) -> bool {
        let solo = u64::from(states::SlotState::STANDALONE.raw()) << LIFECYCLE_SHIFT;
        self.storage.iter().skip(accept.count().get()).any(|row| {
            let meta = Words::new(&row.pair, self.thread).meta().get();
            let state = meta & (STATE_MASK | LIFECYCLE_MASK | EXHAUSTED_MASK);
            state == solo | ((Phase::Pending as u64) << route::AUX_SHIFT)
                || state == solo | ((Phase::InFlight as u64) << route::AUX_SHIFT)
        })
    }
}
