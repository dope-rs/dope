use crate::conn;
use crate::conn::wire::ingress::frames::record::{
    FrameRecord, Records, records::Datagrams, sources,
};
use crate::errors::detail;
use crate::stream::Recv;
use o3::alloc::array;
use o3::base::Either;
use o3::depot::{array::init, capacity};
use sources::Payload;
use std::{collections::VecDeque, mem};

pub(in crate::conn::wire::ingress::frames::record) fn datagrams<'q, B: Recv>(
    records: &Records<'_, '_, '_, '_, '_, '_, '_, '_>,
    backing: &impl sources::Backing<B>,
    queue: &'q mut VecDeque<B>,
) -> Result<Datagrams<'q, B>, detail::Unavailable> {
    let count = records.payloads.datagrams;
    let values = match count {
        0 => Either::Left(None),
        _ => {
            let mut values = records
                .as_slice()
                .iter()
                .filter_map(FrameRecord::datagram)
                .map(|(wire, plan)| {
                    let payload = Payload::try_new(records.body(), wire.clone(), plan.range())
                        .map_err(detail::Unavailable::Backing)?;
                    backing
                        .datagram(payload)
                        .map_err(detail::Unavailable::Backing)
                });
            if count == 1 {
                Either::Left(values.next().transpose()?)
            } else {
                let block = array::raw::Block::<mem::MaybeUninit<B>, usize>::try_new(count, ())
                    .map_err(|error| detail::Unavailable::Allocation {
                        error,
                        requested: count,
                    })?;
                // SAFETY: read increments datagrams exactly when assigning a payload to a row.
                // This same immutable table supplies the entries and the allocation extent.
                // try_fill drops every initialized element on failure.
                Either::Right(unsafe { block.try_fill(values) }?.into_vec().into_iter())
            }
        }
    };
    queue
        .try_reserve(count)
        .map_err(|error| detail::Unavailable::Queue {
            error,
            requested: count,
        })?;
    Ok(Datagrams { queue, values })
}

pub(super) fn sort<'slots, 'wire>(
    indices: &mut init::Prefix<'_, '_, capacity::Key<'slots, u8>, { conn::MAX_FRAMES_PER_PACKET }>,
    frames: &init::Prefix<'_, 'slots, FrameRecord<'wire>, { conn::MAX_FRAMES_PER_PACKET }>,
) {
    let extent = indices.extent();
    let values = indices.as_mut_slice();
    let [first, _, ..] = &*values else {
        return;
    };
    let first = *first;
    if values.is_sorted_by_key(|value| frames.get(*value).id.get()) {
        return;
    }
    let mut scratch = [first; conn::MAX_FRAMES_PER_PACKET];
    let scratch = extent.prefix_mut(&mut scratch);
    for pass in 0..8 {
        let shift = pass * 8;
        let (source, target): (&[_], &mut [_]) = if pass & 1 == 0 {
            (&*values, &mut *scratch)
        } else {
            (&*scratch, &mut *values)
        };
        let mut slots = [0_u16; 256];
        for &value in source {
            let bucket = ((frames.get(value).id.get() >> shift) & 0xff) as usize;
            slots[bucket] += 1;
        }
        let mut start = 0_u16;
        for slot in &mut slots {
            let count = *slot;
            *slot = start;
            start += count;
        }
        for &value in source {
            let bucket = ((frames.get(value).id.get() >> shift) & 0xff) as usize;
            let slot = slots[bucket] as usize;
            // SAFETY: this immutable row prefix supplies both passes' same
            // identities. Prefix sums partition source.len() destinations;
            // each bucket advances once per counted member. The target has
            // the same admitted extent, at most MAX_FRAMES_PER_PACKET.
            *unsafe { target.get_unchecked_mut(slot) } = value;
            slots[bucket] += 1;
        }
    }
}
