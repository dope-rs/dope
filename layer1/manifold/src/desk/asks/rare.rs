use crate::{
    conn,
    desk::{self, lanes},
    io,
};
use o3::{
    data::{bytes, line},
    proof::outcome,
};
use std::cell;

/// state that few questions need
pub(crate) struct Rare<'d, U: desk::Pool> {
    pub(crate) keep: Option<U::Pin>,
    pub(crate) kept: Option<(line::Key<lanes::Crew<'d, U>>, U::Pin)>,
    pub(crate) lost: Option<U::Fault>,
    pub(crate) heap: Heap,
    pub(crate) whole: bool,
    pub(crate) again: bool,
}

/// boxes for reuse
pub(crate) struct Spares<'d, U: desk::Pool>(Vec<Box<Rare<'d, U>>>);

impl<'d, U: desk::Pool> Spares<'d, U> {
    pub(crate) fn new() -> Self {
        Self(Vec::with_capacity(4))
    }

    /// the box of a question, a spare one if it has none
    pub(crate) fn lend<'a>(
        &mut self,
        rare: &'a mut Option<Box<Rare<'d, U>>>,
    ) -> &'a mut Rare<'d, U> {
        rare.get_or_insert_with(|| self.0.pop().unwrap_or_default())
    }

    /// takes a box back and returns its content
    pub(crate) fn give(&mut self, mut rare: Box<Rare<'d, U>>) -> Rare<'d, U> {
        use std::mem::take;
        let was = take(&mut *rare);
        self.0.push(rare);
        was
    }
}

impl<U: desk::Pool> Default for Rare<'_, U> {
    fn default() -> Self {
        Self {
            keep: None,
            kept: None,
            lost: None,
            heap: Heap::default(),
            whole: false,
            again: false,
        }
    }
}

/// bytes of an answer that were copied aside, and what their asker owes for them
#[derive(Default)]
pub(crate) struct Heap {
    bytes: bytes::Rest<Vec<u8>>,
    /// bytes read since the last `put`: they are still lent, so they stay in place
    gone: cell::Cell<u32>,
    loan: Option<conn::Loan>,
}

impl Heap {
    pub(crate) fn put(&mut self, bytes: &[u8]) {
        self.bytes.take(self.gone.take() as usize);
        self.bytes.put(bytes);
    }

    /// takes a whole buffer over, copied only behind other bytes
    pub(crate) fn whole(&mut self, bytes: Vec<u8>) {
        if self.rest().is_empty() {
            self.gone.set(0);
            self.bytes = bytes.into();
        } else {
            self.put(&bytes);
        }
    }

    pub(crate) fn rest(&self) -> &[u8] {
        &self.bytes.as_ref()[self.gone.get() as usize..]
    }

    pub(crate) fn taken(&self, count: u32) {
        self.gone.set(self.gone.get() + count);
    }

    /// a gift for all that it may hold: the asker has moved no more than a question
    pub(crate) fn owe(&mut self, seen: &io::Seen<'_, '_>) -> Result<(), outcome::Dry> {
        let size = self.bytes.capacity() as u32;
        let had = self.loan.as_ref().map_or(0, conn::Loan::size);
        if size <= had {
            return Ok(());
        }
        let more = seen.lend(size - had).ok_or(outcome::Dry)?;
        match &mut self.loan {
            // only who goes becomes another guest
            Some(own) => own.join(more).map_err(|_other| outcome::Dry),
            none => {
                *none = Some(more);
                Ok(())
            }
        }
    }

    /// whether it never held a byte
    pub(crate) const fn is_blank(&self) -> bool {
        self.bytes.capacity() == 0
    }
}
