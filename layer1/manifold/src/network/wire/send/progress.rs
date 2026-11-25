use std::io;

use dope_core::io::{socket::msg, transfer};
use o3::buffer::{
    raw::{Chunk, Scatter as _},
    segments::scatter,
};

use crate::network::wire::send::{self, reclaim};

/// One storage transaction bound to the original admitted input.
#[must_use = "input progress must be finished into the bound send storage"]
pub struct Plan<'a, S: send::Store, I: send::Source<'a>> {
    send: send::Storage<'a, S>,
    cursor: I::Cursor,
    total: transfer::Len,
}

/// Exclusive access to the transaction's cursor.
#[repr(transparent)]
pub struct Input<'p, 'a, I: send::Source<'a>>(&'p mut I::Cursor);

/// A tentative prefix. Advancing it does not change the original until commit.
#[must_use = "a successful traversal must be committed"]
pub struct Parts<'p, 'a, I: send::Source<'a>> {
    owner: &'p mut I::Cursor,
    trial: I::Cursor,
    end: usize,
}

impl<'a, S: send::Store, I: send::Source<'a>> Plan<'a, S, I> {
    pub fn new(send: send::Storage<'a, S>, input: I) -> Self {
        let total = input.bytes();
        Self {
            send,
            cursor: input.cursor(),
            total,
        }
    }

    pub fn parts(&mut self) -> (&mut S, Input<'_, 'a, I>) {
        (&mut self.send, Input(&mut self.cursor))
    }

    pub fn into_storage(self) -> send::Storage<'a, S> {
        self.send
    }

    pub(super) fn consumed(&self) -> usize {
        self.total.into_raw() - self.cursor.remaining()
    }

    pub fn finish(self) -> send::Prepared<'a, reclaim::OnSubmit, send::Plain<'a>> {
        let consumed = send::raw::credit(&self);
        self.send.prepared(consumed)
    }
}

impl<'a, I: send::Source<'a>> Input<'_, 'a, I> {
    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    pub fn remaining(&self) -> usize {
        self.0.remaining()
    }

    pub fn take(&mut self, limit: usize) -> Parts<'_, 'a, I> {
        let trial = *self.0;
        let end = self.remaining().saturating_sub(limit);
        Parts {
            owner: self.0,
            trial,
            end,
        }
    }

    /// Commits the prefix accepted by the writer. An error retains all input.
    pub fn write_to(
        &mut self,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize> {
        I::write(self.0, limit, writer)
    }
}

impl<'a, I: send::Source<'a>> Parts<'_, 'a, I> {
    pub fn take(&mut self) -> impl Iterator<Item = Chunk<'a>> {
        let left = self.trial.remaining() - self.end;
        scatter::Take::new(&mut self.trial, left)
    }

    pub fn commit(self) -> usize {
        let used = self.owner.remaining() - self.trial.remaining();
        *self.owner = self.trial;
        used
    }
}

const _: () = {
    type Slice = send::Plain<'static>;
    type Vectors = msg::Vectored<'static>;
    assert!(size_of::<Input<'static, 'static, Slice>>() == size_of::<&mut &[u8]>());
    assert!(size_of::<Parts<'static, 'static, Vectors>>() <= 6 * size_of::<usize>());
    assert!(
        size_of::<Plan<'static, (), Slice>>()
            == size_of::<send::Storage<'static, ()>>() + size_of::<&[u8]>() + size_of::<usize>()
    );
    assert!(
        size_of::<Plan<'static, (), Vectors>>()
            == size_of::<send::Storage<'static, ()>>()
                + size_of::<msg::raw::Cursor<'static>>()
                + size_of::<usize>()
    );
    assert!(align_of::<Plan<'static, (), Slice>>() == align_of::<send::Storage<'static, ()>>());
};
