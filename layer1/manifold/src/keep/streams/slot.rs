use crate::{
    io,
    keep::{self, live},
};
use dope::timer;
use o3::store::slot;
use std::mem;

/// storage of a stream, reused by later ones
pub struct Slot<W, X>(pub(super) Box<slot::Lodge<mem::MaybeUninit<Guest<X>>, W>>);

/// the message of a stream and the caller's data
pub(super) struct Guest<X> {
    pub(super) message: keep::Message,
    pub(super) own: X,
}

/// an occupied slot
pub(super) type Held<W, X> = Box<slot::Lodge<Guest<X>, W>>;

impl<W, X> Slot<W, X> {
    /// what one costs: its box, 1 KB of its message and 1 KB of what is read out of that, which nobody counts
    pub const SIZE: usize = size_of::<slot::Lodge<mem::MaybeUninit<Guest<X>>, W>>() + 2048;
}

impl<W, X> From<W> for Slot<W, X> {
    fn from(work: W) -> Self {
        Self(slot::Lodge::new(work))
    }
}

pub(super) fn stream<'a, 'd, P: io::Protocol<'d>, X>(
    held: &'a mut Held<P::Work, X>,
    marks: &'a mut live::Marks<[timer::Due]>,
    (at, base): (usize, u32),
) -> crate::keep::Stream<'a, 'd, P, X> {
    use crate::keep::{Live, streams::seat::Seat};
    let slot::Lodge { guest, keep } = &mut **held;
    crate::keep::Stream {
        at,
        own: &mut guest.own,
        live: Live {
            message: &mut guest.message,
            own: keep,
            marks,
            at: at as u32,
            part: Seat(at as u8).part(base),
        },
    }
}
