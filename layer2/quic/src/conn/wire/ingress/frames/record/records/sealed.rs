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
use std::{collections::VecDeque, mem, ops, slice};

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
                let mut fill = array::raw::Fill::new(block);
                let values = loop {
                    let vacant = match fill.next() {
                        ops::ControlFlow::Continue(vacant) => vacant,
                        ops::ControlFlow::Break(block) => break block.into_vec(),
                    };
                    fill = match values.next() {
                        Some(value) => vacant.insert(value?),
                        None => break vacant.into_vec(),
                    };
                };
                Either::Right(values.into_iter())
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
    let values = indices.as_mut_slice();
    let len = values.len();
    if len < 2 || values.is_sorted_by_key(|value| frames.get(*value).id.get()) {
        return;
    }
    if let [left, right] = values {
        mem::swap(left, right);
        return;
    }
    let mut slots = [0_u16; 256];
    let mut common = u64::MAX;
    let mut used = 0;
    for &value in values.iter() {
        let id = frames.get(value).id.get();
        slots[usize::from(id as u8)] += 1;
        common &= id;
        used |= id;
    }
    let mut varying = used ^ common;
    let mut scratch = [mem::MaybeUninit::uninit(); conn::MAX_FRAMES_PER_PACKET];
    let original = values.as_mut_ptr().cast::<mem::MaybeUninit<_>>();
    let mut input = original;
    let mut target = scratch.as_mut_ptr();
    while varying != 0 {
        // SAFETY: the original prefix is initialized. Each scatter below writes
        // its entire disjoint target prefix before it becomes the next input.
        let source = unsafe { slice::from_raw_parts(input, len).assume_init_ref() };
        let shift = varying.trailing_zeros() & !7;
        varying &= !(0xff_u64 << shift);
        let digit = |bits: u64| (bits >> shift) as u8;
        let active = digit(common)..=digit(used);
        let bucket = |value| usize::from(digit(frames.get(value).id.get()));
        if shift != 0 {
            for byte in active.clone() {
                slots[usize::from(byte)] = 0;
            }
            for &value in source.iter() {
                slots[bucket(value)] += 1;
            }
        }
        let mut start = 0_u16;
        for byte in active {
            let slot = &mut slots[usize::from(byte)];
            let count = *slot;
            *slot = start;
            start += count;
        }
        for &value in source.iter() {
            let bucket = bucket(value);
            let slot = slots[bucket];
            slots[bucket] = slot + 1;
            // SAFETY: this immutable row prefix supplies both passes' same
            // identities. Prefix sums partition source.len() destinations;
            // each bucket advances once per counted member. The target has
            // the same admitted extent, at most MAX_FRAMES_PER_PACKET.
            unsafe { (*target.add(usize::from(slot))).write(value) };
        }
        mem::swap(&mut input, &mut target);
    }
    if input != original {
        // SAFETY: only the initialized scratch prefix can differ from original;
        // both disjoint buffers contain room for precisely these `len` keys.
        unsafe { input.copy_to_nonoverlapping(original, len) };
    }
}
