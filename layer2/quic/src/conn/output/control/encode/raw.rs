use o3::buffer::write::{self, consume};
use o3::depot::array;
use o3::{alloc, buffer};
use std::{iter, mem::MaybeUninit};

use crate::conn::output::control::{self, encode::Written, journal::storage, probe, revision};
use crate::conn::wire::path::local;
use crate::wire::frame;

/// # Safety
/// The exclusive packet's initialized count plus its disjoint suffix length fits `Count`.
/// `remaining` is that suffix length. Successful writes append to this packet.
pub(in crate::conn) unsafe trait Transaction:
    write::Sink<Error = consume::Error>
    + AsRef<[u8]>
    + frame::raw::Writer<ExactError: Into<alloc::Error>>
{
    type Count: buffer::raw::Length;

    fn remaining(&self) -> usize;

    /// # Safety
    /// Advance the count only over newly initialized bytes in the returned suffix.
    unsafe fn suffix(&mut self) -> (&mut Self::Count, &mut [MaybeUninit<u8>]);

    /// # Safety
    /// The source's exact size fits the originally admitted, disjoint suffix.
    unsafe fn initialize<I: buffer::raw::Initializer>(
        &mut self,
        source: I,
    ) -> Result<(), Self::ExactError> {
        let added = source.len();
        // SAFETY: the source initializes this exact extent before the count advances.
        let (len, suffix) = unsafe { self.suffix() };
        unsafe { source.initialize(suffix.get_unchecked_mut(..added)) };
        *len = buffer::raw::Length::from_usize(buffer::raw::Length::into_usize(*len) + added);
        Ok(())
    }

    /// # Safety
    /// The same packet admitted this padding in its remaining suffix.
    unsafe fn fill_exact(&mut self, count: usize, byte: u8) -> Result<(), Self::ExactError> {
        // SAFETY: the complete padding is initialized before publication.
        let (len, suffix) = unsafe { self.suffix() };
        unsafe { suffix.as_mut_ptr().write_bytes(byte, count) };
        *len = buffer::raw::Length::from_usize(buffer::raw::Length::into_usize(*len) + count);
        Ok(())
    }
}

// SAFETY: Spare lends the original packet's paired count and unpublished suffix.
unsafe impl<const TAG: usize, T> Transaction for write::raw::Spare<'_, TAG, T> {
    type Count = u32;

    fn remaining(&self) -> usize {
        self.remaining()
    }

    unsafe fn suffix(&mut self) -> (&mut u32, &mut [MaybeUninit<u8>]) {
        unsafe { self.spare_parts() }
    }
}

// SAFETY: Slice retains the initialized prefix and its separate bounded spare.
unsafe impl Transaction for write::raw::Slice<'_> {
    type Count = usize;

    fn remaining(&self) -> usize {
        self.remaining()
    }

    unsafe fn suffix(&mut self) -> (&mut usize, &mut [MaybeUninit<u8>]) {
        unsafe { self.spare_parts() }
    }
}

pub(super) fn ready<const MASK: u16, const ONLY: bool>(
    set: &storage::Set,
) -> impl Iterator<Item = (revision::Key, &storage::Slot)> {
    let mut bits = if ONLY && set.bits != MASK {
        0
    } else {
        set.ready_bits & MASK
    };
    let mut next = None;
    iter::from_fn(move || {
        loop {
            if let Some(index) = next {
                // SAFETY: the lane's last row and each predecessor stay live in this shared set.
                let row = unsafe { storage::raw::entry(set, index) };
                next = row.1.hook.prev_index();
                return Some(row);
            }
            if bits == 0 {
                return None;
            }
            let bit = 1 << bits.trailing_zeros();
            bits &= !bit;
            next = control::Lane::from_bit(bit)?.bind(&set.ready).last();
        }
    })
}

pub(super) fn flight(set: &storage::Set) -> impl Iterator<Item = (revision::Key, &storage::Slot)> {
    let mut next = set.flight.cursor;
    iter::from_fn(move || {
        // SAFETY: the retained flight cursor and its successors all belong to this set.
        let row = unsafe { storage::raw::entry(set, next?) };
        next = row.1.hook.next_index();
        Some(row)
    })
}

#[derive(Clone, Copy)]
pub(in crate::conn) enum Sent {
    None,
    Handshake,
    DataBlocked,
    Local(array::Index<{ crate::conn::MAX_ACTIVE_CONNECTION_IDS }>),
    Challenge(probe::Position),
    Response(probe::Position),
}

impl Sent {
    /// # Safety
    /// Encoded slots stay initialized in their original stores; ready indices reflect all compactions.
    /// `rest` is the same packet's complete unread suffix of distinct selected controls.
    pub(in crate::conn) unsafe fn into(
        self,
        probes: &mut probe::State,
        local: &mut local::State,
        rest: &mut [Written],
        bytes: usize,
    ) {
        match self {
            Sent::None | Sent::Handshake | Sent::DataBlocked => {}
            Sent::Local(index) => unsafe { local::raw::publish(local, index) },
            Sent::Challenge(index) => unsafe { probe::raw::challenge(probes, index, bytes) },
            Sent::Response(index) => {
                let moved = unsafe { probe::raw::response(probes, index) };
                if let Some(moved) = moved {
                    for next in rest {
                        if let Sent::Response(index) = &mut next.sent {
                            moved.apply(index);
                        }
                    }
                }
            }
        }
    }
}
