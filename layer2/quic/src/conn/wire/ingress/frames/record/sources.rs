use std::{mem, num::NonZero, ops};

use dope::manifold::network::datagram::packet;
use o3::buffer::storage::provided;
use o3::buffer::write::{Sink as _, SpareExt as _};
use o3::buffer::{bytes, bytes::scope, hold, resident, storage};

use crate::conn::wire::ingress::frames::record;
use crate::errors::detail;
use crate::stream::{self, retain};
use crate::wire::frame::body;
use crate::wire::ranges::Mask;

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
    ) -> Result<bytes::Source<'body, stream::Projection<B>>, detail::Backing>;
}

pub(in crate::conn::wire::ingress) trait Source<B: stream::Recv>:
    Sized
{
    type Backing: Backing<B>;

    fn prepare<'wire>(
        self,
        records: &mut record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        ranges: &Mask,
    ) -> Result<Self::Backing, detail::Preparation>;
}

impl<'body> Payload<'body> {
    pub(in crate::conn) fn try_new(
        body: &'body [u8],
        wire: ops::Range<usize>,
        compact: ops::Range<usize>,
    ) -> Result<Self, detail::Backing> {
        let bytes = body::resolve(body, wire.clone()).map_err(detail::Backing::Body)?;
        Ok(Self {
            wire,
            compact,
            bytes,
        })
    }
}

impl<B: stream::Recv> Source<B> for () {
    type Backing = Self;

    fn prepare<'wire>(
        self,
        _: &mut record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        _: &Mask,
    ) -> Result<Self::Backing, detail::Preparation> {
        Ok(self)
    }
}

impl<B: stream::Recv> Backing<B> for () {
    fn datagram(&self, payload: Payload<'_>) -> Result<B, detail::Backing> {
        B::try_copy(payload.bytes).map_err(detail::Backing::Capacity)
    }

    fn stream<'body>(
        &self,
        payload: Payload<'body>,
    ) -> Result<bytes::Source<'body, stream::Projection<B>>, detail::Backing> {
        Ok(bytes::Source::Borrowed(payload.bytes))
    }
}

pub(in crate::conn::wire::ingress) enum Storage<A> {
    Driver { packet: A, base: usize },
    Compact(storage::Shared),
}

impl<'d, P: packet::Backing, Y: resident::Payer, const ADAPTIVE: bool>
    Source<stream::RecvBuffer<'d, ADAPTIVE>> for (&scope::Selection<P>, packet::Retainer<'d, Y>)
where
    P::Storage: provided::Frozen<'d, Payer = Y>,
    <P::Storage as provided::Frozen<'d>>::Account: retain::Retain<'d>,
{
    type Backing = Storage<<P::Storage as provided::Frozen<'d>>::Account>;

    fn prepare<'wire>(
        self,
        records: &mut record::Records<'_, '_, '_, 'wire, '_, '_, '_, '_>,
        ranges: &Mask,
    ) -> Result<Self::Backing, detail::Preparation> {
        const POLICY: hold::Policy = hold::Policy::new(1, 4);
        let bytes = records.payloads.bytes;
        let Some(logical) = NonZero::new(bytes) else {
            return Ok(Storage::Compact(storage::Shared::new()));
        };
        let (auth, retainer) = self;
        let source = auth.source();
        if ADAPTIVE && !POLICY.can_share(logical, source.backing()) {
            return Storage::compact(logical, records, ranges);
        }
        match retainer.try_retain(source) {
            Ok(packet) => Ok(Storage::Driver {
                packet,
                base: auth.start(),
            }),
            Err(packet::Cause::Disabled | packet::Cause::Account(_)) if ADAPTIVE => {
                Storage::compact(logical, records, ranges)
            }
            Err(error) => Err(detail::Preparation::Retention(error)),
        }
    }
}

impl<A> Storage<A> {
    fn buffer<'d, const ADAPTIVE: bool>(
        &self,
        payload: Payload<'_>,
    ) -> Result<stream::Projection<stream::RecvBuffer<'d, ADAPTIVE>>, detail::Projection>
    where
        A: retain::Retain<'d>,
    {
        match self {
            Self::Driver { packet, base } => {
                let start =
                    base.checked_add(payload.wire.start)
                        .ok_or(detail::Projection::Start {
                            base: *base,
                            offset: payload.wire.start,
                        })?;
                let end = base
                    .checked_add(payload.wire.end)
                    .ok_or(detail::Projection::End {
                        base: *base,
                        offset: payload.wire.end,
                    })?;
                packet
                    .try_get(start..end)
                    .map_err(detail::Projection::Driver)
            }
            Self::Compact(bytes) => stream::Projection::try_compact(bytes, payload.compact),
        }
    }

    fn compact(
        logical: NonZero<usize>,
        records: &mut record::Records<'_, '_, '_, '_, '_, '_, '_, '_>,
        ranges: &Mask,
    ) -> Result<Self, detail::Preparation> {
        let body = records.body();
        let mut compact =
            storage::Owned::try_with(logical.get()).map_err(detail::Preparation::Storage)?;
        let mut writer = compact.spare();
        for record in records.frames.as_mut_slice() {
            if let Some((data, payload)) = record.stored_dgram() {
                let bytes = body::resolve(body, data.clone())
                    .map_err(detail::Copying::from)
                    .map_err(detail::Preparation::Copy)?;
                payload.start = writer.len() as u16;
                writer
                    .write_slice(bytes)
                    .map_err(detail::Copying::from)
                    .map_err(detail::Preparation::Copy)?;
            }
        }
        for &index in records.receives.as_slice() {
            if let record::Kind::Stream(row) = &mut records.frames.get_mut(index).kind
                && matches!(row.admission, record::Status::Stream(_))
            {
                row.payload.start = writer.len() as u16;
                row.payload
                    .record
                    .try_copy(ranges, body, row.data(), &mut writer)
                    .map_err(detail::Preparation::Copy)?;
            }
        }
        writer
            .try_complete()
            .map_err(detail::Preparation::Incomplete)?;
        Ok(Storage::Compact(compact.freeze()))
    }
}

impl<'d, A: retain::Retain<'d>, const ADAPTIVE: bool> Backing<stream::RecvBuffer<'d, ADAPTIVE>>
    for Storage<A>
{
    fn datagram(
        &self,
        payload: Payload<'_>,
    ) -> Result<stream::RecvBuffer<'d, ADAPTIVE>, detail::Backing> {
        self.buffer(payload)
            .map(stream::Projection::into_inner)
            .map_err(detail::Backing::Payload)
    }

    fn stream<'body>(
        &self,
        payload: Payload<'body>,
    ) -> Result<
        bytes::Source<'body, stream::Projection<stream::RecvBuffer<'d, ADAPTIVE>>>,
        detail::Backing,
    > {
        Ok(bytes::Source::Owned(
            self.buffer(payload).map_err(detail::Backing::Payload)?,
        ))
    }
}

const _: () = assert!(mem::size_of::<detail::Projection>() == 4 * mem::size_of::<usize>());
