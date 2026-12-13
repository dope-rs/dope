use crate::conn::wire::ingress::frames::record::{
    FrameRecord, Records, records::Datagrams, sources,
};
use crate::errors::detail;
use crate::stream::Recv;
use o3::alloc::array;
use o3::base::Either;
use sources::Payload;
use std::{collections::VecDeque, mem, ops};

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
