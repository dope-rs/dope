use crate::{codec, stream};
use std::ops;

/// a lost packet reduced to the frames worth resending
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Sifted {
    pub(crate) end: usize,
    pub(crate) rest: usize,
}

impl Sifted {
    /// moves the frames worth resending to `to`, those past `limit` into `rest`
    pub(crate) fn sift(
        page: &mut [u8],
        frames: ops::Range<usize>,
        to: usize,
        limit: usize,
        gone: &[stream::Id],
        rest: &mut [u8],
    ) -> Self {
        let base = to.min(frames.start);
        let mut end = base;
        let mut run = frames.start;
        let mut at = run;
        let mut spill = None;
        let mut room = limit.saturating_sub(to);
        while at < frames.end {
            use crate::codec::Reader;
            let mut input = Reader::new(&page[at..frames.end]);
            let Ok(frame) = codec::Frame::read(&mut input) else {
                break;
            };
            let next = frames.end - input.left();
            let keep = match frame {
                codec::Frame::Stream { id, .. } => !gone.contains(&id),
                codec::Frame::Reset { .. }
                | codec::Frame::Stop { .. }
                | codec::Frame::Max(_)
                | codec::Frame::Issue { .. }
                | codec::Frame::Retire(_)
                | codec::Frame::Token(_)
                | codec::Frame::Done => true,
                _ => false,
            };
            if !keep {
                if let Some(ref mut size) = spill {
                    append(&page[run..at], rest, size);
                } else {
                    slide(page, run..at, &mut end);
                }
                run = next;
            } else if spill.is_none() {
                if next - at <= room {
                    room -= next - at;
                } else if let Some((head, len, count, size)) = cut(&frame, room, rest)
                    && codec::Writer::new(&mut page[at + head..next - len])
                        .varint(count)
                        .is_ok()
                {
                    if size != 0 {
                        page[at] &= !1;
                    }
                    let start = next - len;
                    let prefix = at + head + count.size();
                    let stop = start + count.get() as usize;
                    if prefix == start {
                        slide(page, run..stop, &mut end);
                    } else {
                        slide(page, run..prefix, &mut end);
                        slide(page, start..stop, &mut end);
                    }
                    spill = Some(size);
                    run = next;
                } else {
                    slide(page, run..at, &mut end);
                    spill = Some(0);
                    run = at;
                }
            }
            at = next;
        }
        let rest = if let Some(mut size) = spill {
            append(&page[run..at], rest, &mut size);
            size
        } else {
            slide(page, run..at, &mut end);
            0
        };
        if base < to && end > base {
            page.copy_within(base..end, to);
        }
        Self {
            end: to + (end - base),
            rest,
        }
    }
}

fn slide(page: &mut [u8], run: ops::Range<usize>, end: &mut usize) {
    let len = run.len();
    if len != 0 && run.start != *end {
        page.copy_within(run, *end);
    }
    *end += len;
}

fn append(run: &[u8], rest: &mut [u8], size: &mut usize) {
    rest[*size..][..run.len()].copy_from_slice(run);
    *size += run.len();
}

fn cut(
    frame: &codec::Frame<'_>,
    room: usize,
    rest: &mut [u8],
) -> Option<(usize, usize, codec::Varint, usize)> {
    use crate::packet::PIECE;
    let codec::Frame::Stream {
        id,
        offset,
        bytes,
        fin,
    } = *frame
    else {
        return None;
    };
    let off = if offset == codec::Varint::ZERO {
        0
    } else {
        offset.size()
    };
    let head = 1 + codec::Varint::from(id).size() + off;
    let room = room.checked_sub(head)?;
    if room <= PIECE {
        return None;
    }
    let count = codec::Varint::fit(room);
    let len = bytes.len();
    if count >= len {
        return Some((head, len, codec::Varint::from(len as u32), 0));
    }
    let tail = codec::Frame::Stream {
        id,
        offset: codec::Varint::new(offset.get() + count as u64)?,
        bytes: &bytes[count..],
        fin,
    };
    let mut out = codec::Writer::new(rest);
    tail.write(&mut out).ok()?;
    Some((head, len, codec::Varint::from(count as u32), out.at()))
}
