use dope_quic::{codec, stream};

/// a flow control limit
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Limit {
    Data(codec::Varint),
    Stream(stream::Id, codec::Varint),
    Streams(stream::Dir, codec::Varint),
}

impl Limit {
    pub(super) fn read(input: &mut &[u8], kind: u8) -> Self {
        use crate::common::rfc::varint;
        match kind & 3 {
            0 => Self::Data(varint(input)),
            1 => Self::Stream(varint(input).into(), varint(input)),
            2 => Self::Streams(stream::Dir::Bi, varint(input)),
            _ => Self::Streams(stream::Dir::Uni, varint(input)),
        }
    }

    pub(super) fn write(self, kind: u8, out: &mut Vec<u8>) {
        use crate::common::rfc::number::put;
        let (more, id, value) = match self {
            Self::Data(value) => (0, None, value),
            Self::Stream(id, value) => (1, Some(id), value),
            Self::Streams(stream::Dir::Bi, value) => (2, None, value),
            Self::Streams(stream::Dir::Uni, value) => (3, None, value),
        };
        out.push(kind + more);
        if let Some(id) = id {
            put(out, id.into());
        }
        put(out, value.get());
    }
}
