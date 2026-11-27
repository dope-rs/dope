use std::{mem, num::NonZero, ops};

use crate::errors::detail;
use crate::{conn, stream, wire::frame};
use conn::wire::{ingress, scratch};
use frames::record;
use ingress::frames;

mod backing;
mod raw;

pub(in crate::conn::wire::ingress) use backing::{Copied, Retained};

pub(in crate::conn) struct Payload<'body> {
    wire: ops::Range<usize>,
    compact: ops::Range<usize>,
    bytes: &'body [u8],
}

pub(in crate::conn) trait Backing<B: stream::Recv> {
    fn datagram(&self, payload: Payload<'_>) -> Result<B, detail::Backing>;
    fn stream<'body>(
        &self,
        payload: Payload<'body>,
    ) -> Result<stream::Payload<'body, B>, detail::Backing>;
}

pub(in crate::conn::wire::ingress) trait Source<B: stream::Recv>:
    Sized
{
    type Backing: Backing<B>;

    fn prepare<'id, 'source>(
        self,
        bytes: usize,
        records: &mut record::Records<'_, '_, '_, 'id, '_, '_, '_, '_>,
        body: frame::Body<'_, 'id>,
        work: &mut scratch::Buffers,
        state: &conn::stream::State<'source, B>,
        permit: frames::CommitPermit<'id>,
    ) -> Result<Self::Backing, detail::Preparation>;
}

pub(super) fn try_datagram<'id, B: stream::Recv>(
    records: &record::Records<'_, '_, '_, 'id, '_, '_, '_, '_>,
    body: frame::Body<'_, 'id>,
    backing: &impl Backing<B>,
) -> Result<(Option<B>, Vec<B>), detail::Unavailable> {
    let entries = records
        .as_slice()
        .iter()
        .filter_map(record::FrameRecord::datagram);
    let Some(count) = NonZero::new(entries.clone().count()) else {
        return Ok((None, Vec::new()));
    };
    let mut values = entries
        .map(|(wire, plan)| backing.datagram(Payload::try_new(body, wire.clone(), plan.range())?));
    if count == NonZero::<usize>::MIN {
        return Ok((
            values
                .next()
                .transpose()
                .map_err(detail::Unavailable::Backing)?,
            Vec::new(),
        ));
    }
    // SAFETY: both passes use the same immutable admitted datagram records.
    let values = unsafe { raw::try_datagram(count, values) }?;
    Ok((None, values))
}

impl<'body> Payload<'body> {
    pub(in crate::conn) fn try_new(
        body: frame::Body<'body, '_>,
        wire: ops::Range<usize>,
        compact: ops::Range<usize>,
    ) -> Result<Self, detail::Backing> {
        let bytes = body.resolve(wire.clone()).map_err(detail::Backing::Body)?;
        Ok(Self {
            wire,
            compact,
            bytes,
        })
    }
}

const _: () = assert!(mem::size_of::<detail::Projection>() == 4 * mem::size_of::<usize>());
