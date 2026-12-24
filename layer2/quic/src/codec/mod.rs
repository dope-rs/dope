use crate::stream;

mod ack;
mod code;
mod frame;
mod ids;
mod params;
mod part;
mod reader;
mod varint;
mod writer;

pub(crate) use ack::Ack;
pub use code::Code;
pub(crate) use frame::Frame;
pub(crate) use ids::Ids;
pub(crate) use params::Params;
pub(crate) use part::Part;
pub use reader::Reader;
pub use varint::Varint;
pub(crate) use writer::Writer;

/// frame types written in more than one place (RFC 9000, 19)
pub(crate) const ACK: u8 = 2;
pub(crate) const STREAM: u8 = 0x0a;
pub(crate) const DATAGRAM: u8 = 0x31;

type Read<'a, T> = Result<(T, &'a mut [u8]), Short>;

/// a whole stream in one frame
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Whole<'a> {
    pub(crate) id: stream::Id,
    pub(crate) bytes: &'a mut [u8],
}

impl<'a> Whole<'a> {
    pub(crate) fn read(frames: &'a mut [u8]) -> Read<'a, Self> {
        let mut input = Reader::new(frames);
        let kind = input.byte()?;
        let id = input.varint()?.into();
        let (count, left) = part::size(input, kind & 2 != 0)?;
        let (bytes, rest) = part::cut(frames, left, count)?;
        Ok((Self { id, bytes }, rest))
    }
}

pub(crate) fn datagram(frames: &mut [u8]) -> Read<'_, &mut [u8]> {
    let mut input = Reader::new(frames);
    let kind = input.byte()?;
    let (count, left) = part::size(input, kind & 1 != 0)?;
    part::cut(frames, left, count)
}

/// a flow control limit: connection, stream, or number of streams
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Limit {
    Data(Varint),
    Stream(stream::Id, Varint),
    Streams(stream::Dir, Varint),
}

/// the input ended inside a field
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Short;
