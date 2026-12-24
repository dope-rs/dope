use crate::{codec, stream};

/// a STREAM frame
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct Part<'a> {
    pub(crate) id: stream::Id,
    pub(crate) offset: codec::Varint,
    pub(crate) fin: bool,
    pub(crate) bytes: &'a mut [u8],
}

impl<'a> Part<'a> {
    pub(crate) fn read(frames: &'a mut [u8]) -> codec::Read<'a, Self> {
        let mut input = codec::Reader::new(frames);
        let kind = input.byte()?;
        let (id, offset) = head(&mut input, kind)?;
        let (count, left) = size(input, kind & 2 != 0)?;
        let (bytes, rest) = cut(frames, left, count)?;
        let fin = kind & 1 != 0;
        let part = Self {
            id,
            offset,
            fin,
            bytes,
        };
        Ok((part, rest))
    }
}

impl<'a> From<codec::Whole<'a>> for Part<'a> {
    fn from(codec::Whole { id, bytes }: codec::Whole<'a>) -> Self {
        Self {
            id,
            offset: codec::Varint::ZERO,
            fin: true,
            bytes,
        }
    }
}

pub(super) fn head(
    input: &mut codec::Reader<'_>,
    kind: u8,
) -> Result<(stream::Id, codec::Varint), codec::Short> {
    let id = input.varint()?.into();
    if kind & 4 == 0 {
        return Ok((id, codec::Varint::ZERO));
    }
    Ok((id, input.varint()?))
}

/// length of the frame's data, and of the input from there on
pub(super) fn size(
    mut input: codec::Reader<'_>,
    is_told: bool,
) -> Result<(usize, usize), codec::Short> {
    let mut count = input.left();
    if is_told {
        count = input.varint()?.get() as usize;
    }
    Ok((count, input.left()))
}

pub(super) fn cut(frames: &mut [u8], left: usize, count: usize) -> codec::Read<'_, &mut [u8]> {
    let at = frames.len() - left;
    frames[at..].split_at_mut_checked(count).ok_or(codec::Short)
}
