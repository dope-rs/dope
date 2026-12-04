pub(in crate::conn) mod log;
pub(in crate::conn) mod peer;
pub(in crate::conn) mod queue;
mod state;

pub(in crate::conn) use state::State;

use crate::{conn, stream, wire};

use crate::stream::outbound;
use conn::output::control::encode::Transaction;
use o3::{buffer, depot::queue::pool};
use std::{mem::MaybeUninit, ptr};
use stream::send;
use wire::{frame, stream::Id};

struct Prepared<'source, 'd> {
    cursor: &'source mut queue::Cursor,
    chunks: pool::View<'source, send::Buffer<'d>>,
    range: outbound::Range,
    start: u64,
}

// SAFETY: the only issuers are the original Entry's fresh prefix and the
// same State's active journal node after its owner-generation lookup.
// Their exclusive loan retains the exact initialized lane until this write.
unsafe impl buffer::raw::Initializer for Prepared<'_, '_> {
    fn len(&self) -> usize {
        self.range.len_usize()
    }

    unsafe fn initialize(self, target: &mut [MaybeUninit<u8>]) {
        use o3::buffer::{raw::Chunks as _, segments::scatter};
        use o3::depot::{index::Initialized, raw::Proof};

        let length = target.len();
        let mut left = length;
        if left == 0 {
            return;
        }
        let mut target = target.as_mut_ptr();
        let offset = self.range.offset();
        let (mut nodes, mut start) = match self.cursor.index {
            Some(index) if self.cursor.start <= offset => {
                // SAFETY: the original cursor still names a member of this lane.
                let nodes =
                    unsafe { Proof::<_, Initialized<()>>::new((self.chunks, index)) }.into();
                (nodes, self.cursor.start)
            }
            _ => (self.chunks.iter(), self.start),
        };
        let mut skip = (offset - start) as usize;
        while let Some((index, segment)) = nodes.next_entry() {
            let len = segment.len();
            if skip >= len {
                skip -= len;
                start += len as u64;
                continue;
            }
            let first = left == length;
            if first && self.cursor.index != Some(index) {
                self.cursor.segments = scatter::raw::Position::new();
                self.cursor.index = Some(index);
                self.cursor.start = start;
            }
            let take = left.min(len - skip);
            let bytes = match segment {
                send::Buffer::Inline(bytes) => Some(bytes.as_ref()),
                send::Buffer::Copied(bytes) => Some(bytes.as_slice()),
                send::Buffer::Owned(bytes) => Some(bytes.as_slice()),
                send::Buffer::Allocated(bytes) => Some(bytes.as_ref()),
                send::Buffer::Complete(bytes) => Some(bytes.as_ref()),
                send::Buffer::Retained(source) => {
                    // SAFETY: this source retains the original rebased checkpoint.
                    let mut cursor = if first {
                        unsafe { source.resume(&mut self.cursor.segments, skip) }
                    } else {
                        source.chunks()
                    };
                    for bytes in scatter::Take::<_>::new(&mut cursor, take) {
                        let bytes = bytes.bytes();
                        // SAFETY: the admitted destination and selected source
                        // retain disjoint initialized intervals of this exact length.
                        unsafe {
                            ptr::copy_nonoverlapping(bytes.as_ptr(), target.cast(), bytes.len());
                            target = target.add(bytes.len());
                        }
                    }
                    None
                }
            };
            if let Some(bytes) = bytes {
                // SAFETY: skip < len and take <= len - skip; the original Node
                // owns this initialized interval and the target admits all remaining bytes.
                unsafe {
                    ptr::copy_nonoverlapping(bytes.as_ptr().add(skip), target.cast(), take);
                    target = target.add(take);
                }
            }
            left -= take;
            if left == 0 {
                return;
            }
            skip = 0;
            start += len as u64;
        }
    }
}

impl Prepared<'_, '_> {
    /// The same packet issuer admitted the header and this source interval.
    unsafe fn write<W: Transaction>(self, id: Id, out: &mut W) -> Result<(), W::ExactError> {
        // SAFETY: the original fresh or active journal range retains its
        // source, and its complete wire length fits this unchanged packet suffix.
        unsafe {
            frame::write_stream(out, id, self.range)?;
            if self.range.len() != 0 {
                out.initialize(self)?;
            }
        }
        Ok(())
    }
}
