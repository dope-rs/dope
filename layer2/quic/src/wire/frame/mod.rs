use crate::wire::{stream, varint};

pub mod ack;
pub(crate) mod body;
pub mod close;
pub mod decode;

#[derive(Clone, Debug)]
pub struct Projection;

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Boundary {
    More,
    End,
}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
#[derive(Debug)]
pub enum Length {
    Implicit,
    Explicit,
}

pub const TYPE_PADDING: u8 = 0x00;
pub const TYPE_PING: u8 = 0x01;
pub const TYPE_ACK: u8 = 0x02;
pub const TYPE_ACK_ECN: u8 = 0x03;
pub const TYPE_RESET_STREAM: u8 = 0x04;
pub const TYPE_STOP_SENDING: u8 = 0x05;
pub const TYPE_CRYPTO: u8 = 0x06;
pub const TYPE_NEW_TOKEN: u8 = 0x07;
pub const TYPE_STREAM_BASE: u8 = 0x08;
pub const STREAM_FLAG_OFF: u8 = 0x04;
pub const STREAM_FLAG_LEN: u8 = 0x02;
pub const STREAM_FLAG_FIN: u8 = 0x01;
pub const TYPE_MAX_DATA: u8 = 0x10;
pub const TYPE_MAX_STREAM_DATA: u8 = 0x11;
pub const TYPE_MAX_STREAMS_BIDI: u8 = 0x12;
pub const TYPE_MAX_STREAMS_UNI: u8 = 0x13;
pub const TYPE_DATA_BLOCKED: u8 = 0x14;
pub const TYPE_STREAM_DATA_BLOCKED: u8 = 0x15;
pub const TYPE_STREAMS_BLOCKED_BIDI: u8 = 0x16;
pub const TYPE_STREAMS_BLOCKED_UNI: u8 = 0x17;
pub const TYPE_NEW_CONNECTION_ID: u8 = 0x18;
pub const TYPE_RETIRE_CONNECTION_ID: u8 = 0x19;
pub const TYPE_CONNECTION_CLOSE: u8 = 0x1c;
pub const TYPE_CONNECTION_CLOSE_APP: u8 = 0x1d;
pub const TYPE_HANDSHAKE_DONE: u8 = 0x1e;
pub const TYPE_PATH_CHALLENGE: u8 = 0x1a;
pub const TYPE_PATH_RESPONSE: u8 = 0x1b;
pub const TYPE_DATAGRAM: u8 = 0x30;
pub const TYPE_DATAGRAM_LEN: u8 = 0x31;
pub(crate) const MAX_ADDITIONAL_ACK_RANGES: usize = 256;

const _: () = assert!(std::mem::size_of::<Boundary>() == std::mem::size_of::<bool>());
const _: () = assert!(std::mem::align_of::<Boundary>() == std::mem::align_of::<bool>());
const _: () = assert!(std::mem::size_of::<Length>() == std::mem::size_of::<bool>());
const _: () = assert!(std::mem::align_of::<Length>() == std::mem::align_of::<bool>());

pub(crate) unsafe fn write_ack<const REQUESTED: bool, W: raw::Writer<REQUESTED>>(
    out: &mut W,
    largest: varint::VarInt,
    delay: varint::VarInt,
    first: varint::VarInt,
    count: varint::VarInt,
    pairs: impl Iterator<Item = (varint::VarInt, varint::VarInt)>,
) -> Result<(), W::ExactError> {
    // SAFETY: the issuer admits this header and the selected pair total;
    // each prefix remains in that unchanged original suffix.
    unsafe {
        out.write([
            &[TYPE_ACK],
            largest.pack().as_ref(),
            delay.pack().as_ref(),
            count.pack().as_ref(),
            first.pack().as_ref(),
        ])
    }?;
    for (gap, range) in pairs {
        // SAFETY: this partial sum lies within the same admitted frame.
        unsafe { out.write([gap.pack().as_ref(), range.pack().as_ref()]) }?;
    }
    Ok(())
}

pub(crate) unsafe fn write_crypto<const REQUESTED: bool, W: raw::Writer<REQUESTED>>(
    out: &mut W,
    offset: varint::VarInt,
    len: varint::VarInt,
    data: &[u8],
) -> Result<(), W::ExactError> {
    // SAFETY: the caller retains room for this complete admitted frame.
    unsafe {
        out.write([
            &[TYPE_CRYPTO],
            offset.pack().as_ref(),
            len.pack().as_ref(),
            data,
        ])
    }
}

pub(crate) unsafe fn write_stream<W: raw::Writer>(
    out: &mut W,
    id: stream::Id,
    range: crate::stream::outbound::Range,
) -> Result<(), W::ExactError> {
    use o3::base::num::bounded;

    let offset = varint::VarInt::from_bounded(bounded::U64::mask(range.offset()));
    let len = varint::VarInt::from_bounded(bounded::U64::mask(range.len()));
    let boundary = match range.boundary() {
        crate::stream::send::Boundary::More => Boundary::More,
        crate::stream::send::Boundary::End => Boundary::End,
    };
    // SAFETY: the original stream selection admits this complete header.
    unsafe { write_parts(out, id, offset, boundary, Length::Explicit, len, &[]) }
}

unsafe fn write_parts<W: raw::Writer>(
    out: &mut W,
    id: stream::Id,
    offset: varint::VarInt,
    boundary: Boundary,
    length: Length,
    len: varint::VarInt,
    data: &[u8],
) -> Result<(), W::ExactError> {
    let mut ty = TYPE_STREAM_BASE;
    let offset = if offset != varint::VarInt::ZERO {
        ty |= STREAM_FLAG_OFF;
        offset.pack()
    } else {
        Default::default()
    };
    let len = if matches!(length, Length::Explicit) {
        ty |= STREAM_FLAG_LEN;
        len.pack()
    } else {
        Default::default()
    };
    if matches!(boundary, Boundary::End) {
        ty |= STREAM_FLAG_FIN;
    }
    // SAFETY: the caller retains room for this complete admitted frame.
    unsafe {
        out.write([
            &[ty],
            id.varint().pack().as_ref(),
            offset.as_ref(),
            len.as_ref(),
            data,
        ])
    }
}

pub(crate) unsafe fn write_close<W: raw::Writer>(
    out: &mut W,
    code: close::Code,
    len: varint::VarInt,
    reason: &[u8],
) -> Result<(), W::ExactError> {
    let (ty, code, kind) = match code {
        close::Code::Application(code) => (
            TYPE_CONNECTION_CLOSE_APP,
            code.as_varint().pack(),
            Default::default(),
        ),
        close::Code::Transport {
            error_code,
            frame_type,
        } => (TYPE_CONNECTION_CLOSE, error_code.pack(), frame_type.pack()),
    };
    // SAFETY: the original close issuer admits this full reason and header.
    unsafe {
        out.write([
            &[ty],
            code.as_ref(),
            kind.as_ref(),
            len.pack().as_ref(),
            reason,
        ])
    }
}

pub(crate) mod raw {
    use o3::buffer::write::{self, Sink};
    use std::{convert::Infallible, mem::MaybeUninit, ptr};

    pub(crate) trait Writer<const REQUESTED: bool = false> {
        type ExactError;

        /// Raw destinations require the original admitted, disjoint extent.
        /// Checked reference destinations perform their own admission.
        unsafe fn write<const N: usize>(
            &mut self,
            parts: [&[u8]; N],
        ) -> Result<(), Self::ExactError>;
    }

    impl<W: Sink> Writer for &mut W {
        type ExactError = W::Error;

        unsafe fn write<const N: usize>(
            &mut self,
            parts: [&[u8]; N],
        ) -> Result<(), Self::ExactError> {
            (**self).write_slices(parts)
        }
    }

    impl<W: Sink> Writer<true> for &mut W {
        type ExactError = (W::Error, usize);

        unsafe fn write<const N: usize>(
            &mut self,
            parts: [&[u8]; N],
        ) -> Result<(), Self::ExactError> {
            match (**self).write_slices(parts) {
                Ok(()) => Ok(()),
                Err(error) => Err((error, parts.iter().map(|part| part.len()).sum())),
            }
        }
    }

    impl<const REQUESTED: bool, const TAG: usize, T> Writer<REQUESTED> for write::raw::Spare<'_, TAG, T> {
        type ExactError = Infallible;

        unsafe fn write<const N: usize>(
            &mut self,
            parts: [&[u8]; N],
        ) -> Result<(), Self::ExactError> {
            // SAFETY: the packet issuer retained the complete admitted suffix.
            let (len, spare) = unsafe { self.spare_parts() };
            // SAFETY: the same admitted suffix is disjoint from every part.
            *len += unsafe { copy(spare, parts) } as u32;
            Ok(())
        }
    }

    impl<const REQUESTED: bool> Writer<REQUESTED> for write::raw::Slice<'_> {
        type ExactError = Infallible;

        unsafe fn write<const N: usize>(
            &mut self,
            parts: [&[u8]; N],
        ) -> Result<(), Self::ExactError> {
            // SAFETY: the packet issuer retained the complete admitted suffix.
            let (len, spare) = unsafe { self.spare_parts() };
            // SAFETY: the same admitted suffix is disjoint from every part.
            *len += unsafe { copy(spare, parts) };
            Ok(())
        }
    }

    unsafe fn copy<const N: usize>(spare: &mut [MaybeUninit<u8>], parts: [&[u8]; N]) -> usize {
        let mut target = spare.as_mut_ptr().cast::<u8>();
        let mut added = 0;
        for part in parts {
            // SAFETY: each partial sum lies in the caller's admitted, disjoint extent.
            unsafe {
                ptr::copy_nonoverlapping(part.as_ptr(), target, part.len());
                target = target.add(part.len());
            }
            added += part.len();
        }
        added
    }
}
