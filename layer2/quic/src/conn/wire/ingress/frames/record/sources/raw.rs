use std::{mem, num::NonZero};

use o3::{alloc::array, buffer};

use crate::conn::wire::ingress::bodies::{Cid, Packet};
use crate::conn::wire::{ingress::frames, path::local};
use crate::{errors::detail, stream};

/// # Safety
/// Every source prefix yields at most count items, and natural completion yields
/// exactly count. Preserve their order and any item borrows through cleanup.
pub(in crate::conn::wire::ingress::frames::record) unsafe fn try_datagram<B: stream::Recv>(
    count: NonZero<usize>,
    entries: impl Iterator<Item = Result<B, detail::Backing>>,
) -> Result<Vec<B>, detail::Unavailable> {
    let count = count.get();
    let values =
        array::raw::Block::<mem::MaybeUninit<B>, usize>::try_new(count, ()).map_err(|error| {
            detail::Unavailable::Allocation {
                error,
                requested: count,
            }
        })?;
    // SAFETY: the caller retains the exact source/count proof. Each successful
    // item fills one final slot; o3 owns the initialized prefix and cleanup.
    let values = unsafe {
        values.try_fill(entries.map(|value| value.map_err(detail::Unavailable::Backing)))
    }?;
    Ok(values.into_vec())
}

pub(in crate::conn::wire::ingress) fn project<P: buffer::raw::Source>(
    auth: &Packet<P>,
    route: Option<local::Key>,
) -> (Option<frames::PacketCid<'_>>, &[u8]) {
    let (packet, cid, range) = auth.parts();
    let cid = match cid {
        Cid::None => None,
        Cid::Short(width, pto) => Some(frames::PacketCid {
            routed: route,
            // SAFETY: one_rtt retains the short header and its admitted width together.
            bytes: unsafe { packet.get_unchecked(1..width.end()) },
            pto,
        }),
    };
    // SAFETY: the constructor transfers the authenticated range and its original
    // storage together. Freeze preserves its exact backing, extent and contents.
    (cid, unsafe { packet.get_unchecked(range) })
}
