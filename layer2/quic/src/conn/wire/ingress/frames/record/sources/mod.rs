use std::{mem, ops};

use super as record;
use crate::errors::detail;
use crate::{conn, stream, wire::frame};
use conn::wire::scratch;

mod backing;
pub(super) mod raw;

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

    fn prepare<'wire, 'source>(
        self,
        bytes: usize,
        records: &mut record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        work: &mut scratch::Buffers,
        state: &conn::stream::State<'source, B>,
    ) -> Result<Self::Backing, detail::Preparation>;
}

impl<'body> Payload<'body> {
    pub(in crate::conn) fn try_new(
        body: &'body [u8],
        wire: ops::Range<usize>,
        compact: ops::Range<usize>,
    ) -> Result<Self, detail::Backing> {
        let bytes = frame::body::resolve(body, wire.clone()).map_err(detail::Backing::Body)?;
        Ok(Self {
            wire,
            compact,
            bytes,
        })
    }
}

const _: () = assert!(mem::size_of::<detail::Projection>() == 4 * mem::size_of::<usize>());
