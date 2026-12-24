use crate::{codec, endpoint::net, packet, path, stream, tls};
use dope::timer;
use dope_sys::ring;
use std::ops;

/// header and size limits of the next packet
pub(super) struct Front<'a> {
    head: &'a [u8],
    to: &'a packet::Cid,
    room: Room,
    body: u16,
}

/// what to do when a packet is lost
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Worth {
    Quiet,
    Once,
    Keeps,
    Probe,
    Note,
}

/// position of a packet's frames in its page
#[derive(Clone, Debug)]
pub(in crate::endpoint) struct Spot {
    pub(super) base: u16,
    pub(super) frames: ops::Range<u16>,
    pub(super) worth: Worth,
}

/// a packet being written
pub(in crate::endpoint) struct Open<'d> {
    pub(super) page: net::Page<'d>,
    pub(super) spot: Spot,
    room: Room,
    tail: Tail,
}

#[derive(Clone, Copy)]
struct Room {
    goal: u16,
    most: u16,
    limit: u16,
}

#[derive(Clone, Copy)]
enum Tail {
    Done,
    Stream(stream::Id, u16),
    /// a frame with a header of this size is being filled
    Lent(u16, Worth),
}

impl<'a> Front<'a> {
    pub(super) fn new(head: &'a [u8], to: &'a packet::Cid, size: u16, owed: u16) -> Self {
        let body = head.len() + 1 + to.as_ref().len() + packet::NUMBER;
        let limit = head.len() + usize::from(size) - packet::TAG;
        let count = limit - body;
        let most = (body + count - count % Open::BLOCK) as u16;
        Self {
            head,
            to,
            room: Room {
                goal: most.saturating_sub(owed).max(body as u16),
                most,
                limit: limit as u16,
            },
            body: body as u16,
        }
    }

    pub(super) fn blank<'d>(&self, mut page: net::Page<'d>) -> Open<'d> {
        if let Some(room) = page.get_mut()[self.head.len() + 1..].first_chunk_mut() {
            self.to.lay(room);
        }
        self.open(page)
    }

    fn open<'d>(&self, mut page: net::Page<'d>) -> Open<'d> {
        let base = self.head.len();
        let bytes = page.get_mut();
        bytes[..base].copy_from_slice(self.head);
        bytes[base] = 0x43;
        Open {
            page,
            spot: Spot {
                base: base as u16,
                frames: self.body..self.body,
                worth: Worth::Quiet,
            },
            room: self.room,
            tail: Tail::Done,
        }
    }

    pub(super) fn left(&self) -> usize {
        usize::from(self.room.limit - self.body) - Open::HEAD
    }

    pub(super) fn is_short(&self, frames: &ops::Range<u16>) -> bool {
        self.body + (frames.end - frames.start) > self.room.most
    }

    pub(super) fn again<'d>(
        &self,
        mut page: net::Page<'d>,
        frames: ops::Range<u16>,
        gone: &[stream::Id],
        rest: &mut [u8],
    ) -> (Open<'d>, usize) {
        use crate::packet::Sifted;
        let frames = usize::from(frames.start)..usize::from(frames.end);
        let (body, most) = (usize::from(self.body), usize::from(self.room.most));
        let kept = Sifted::sift(page.get_mut(), frames, body, most, gone, rest);
        let to = self.to.as_ref();
        page.get_mut()[self.head.len() + 1..][..to.len()].copy_from_slice(to);
        let mut open = self.open(page);
        if kept.end > body {
            open.spot.frames.end = kept.end as u16;
            open.room.goal = open.room.goal.max(open.spot.frames.end);
            open.spot.worth = Worth::Keeps;
        }
        (open, kept.rest)
    }

    pub(super) fn note<'d>(&self, page: net::Page<'d>, frame: &codec::Frame<'_>) -> Open<'d> {
        let mut open = self.blank(page);
        open.room.goal = open.room.limit;
        if open.frame(frame).is_ok() {
            let rest = open.rest();
            rest.fill(0);
            let count = rest.len();
            open.grow(count, Worth::Note);
        }
        open
    }

    pub(super) fn probe<'d>(&self, page: net::Page<'d>) -> Open<'d> {
        let mut open = self.note(page, &codec::Frame::Ping);
        open.spot.worth = Worth::Probe;
        open
    }
}

impl Spot {
    pub(super) fn is_blank(&self) -> bool {
        self.frames.is_empty()
    }

    pub(super) fn size(&self, end: usize) -> u16 {
        end as u16 - self.base
    }

    fn grow(&mut self, count: usize, worth: Worth) {
        self.frames.end += count as u16;
        self.worth = self.worth.max(worth);
    }
}

impl Room {
    const PACKET: u16 = (packet::SMALL - packet::TAG) as u16;
    const GAP: u16 = 64;

    /// end of the padded packet: at least the minimum, in whole blocks if there is room
    fn end(&self, Spot { base, frames, .. }: &Spot) -> u16 {
        let body = frames.start;
        let end = frames.end.max(base + Self::PACKET);
        let whole = body + (end - body).next_multiple_of(Open::BLOCK as u16);
        if whole > self.most {
            end
        } else if self.most - whole < Self::GAP {
            self.most
        } else {
            whole
        }
    }
}

impl Open<'_> {
    pub(super) const HEAD: usize = 3;
    /// longest STREAM header before the length
    const FRONT: usize = 1 + 8 + 8;
    const BLOCK: usize = 16;

    fn rest(&mut self) -> &mut [u8] {
        &mut self.page.get_mut()[self.spot.frames.end as usize..self.room.goal as usize]
    }

    fn grow(&mut self, count: usize, worth: Worth) {
        self.spot.grow(count, worth);
        self.tail = Tail::Done;
    }

    pub(super) fn frame(&mut self, frame: &codec::Frame<'_>) -> Result<(), ring::Full> {
        let mut out = codec::Writer::new(self.rest());
        frame.write(&mut out)?;
        let count = out.at();
        let worth = match frame {
            codec::Frame::Ping | codec::Frame::Ask(_) | codec::Frame::Answer(_) => Worth::Once,
            frame if frame.is_asking() => Worth::Keeps,
            _ => Worth::Quiet,
        };
        self.grow(count, worth);
        Ok(())
    }

    pub(super) fn stream(
        &mut self,
        (id, from): (stream::Id, u64),
        bytes: &[u8],
        fin: bool,
    ) -> Option<usize> {
        use crate::packet::PIECE;
        let room = self.lend((id, from), bytes.len().min(PIECE))?;
        let count = room.len().min(bytes.len());
        room[..count].copy_from_slice(&bytes[..count]);
        self.sent(id, count, fin && count == bytes.len());
        Some(count)
    }

    pub(super) fn spare(&mut self) -> usize {
        self.rest().len().saturating_sub(1 + 8 + 8 + 2)
    }

    pub(super) fn last(&mut self, id: stream::Id) -> Option<&mut u8> {
        match self.tail {
            Tail::Stream(last, at) if last == id => self.page.get_mut().get_mut(at as usize),
            _ => None,
        }
    }

    /// reserves a frame with at least `most` bytes of data
    pub(super) fn lend(&mut self, (id, from): (stream::Id, u64), most: usize) -> Option<&mut [u8]> {
        let (start, end) = (self.spot.frames.end, self.room.goal);
        if usize::from(end.saturating_sub(start)) < Self::FRONT {
            return self.tight((id, from), most);
        }
        let rest = &mut self.page.get_mut()[start as usize..end as usize];
        let head = head(rest.first_chunk_mut()?, id, from)? + 2;
        let room = rest.get_mut(head..).filter(|room| room.len() >= most)?;
        self.tail = Tail::Lent(head as u16, Worth::Keeps);
        Some(room)
    }

    /// `lend` for the last few bytes of a packet
    #[cold]
    fn tight(&mut self, (id, from): (stream::Id, u64), most: usize) -> Option<&mut [u8]> {
        let (start, end) = (self.spot.frames.end, self.room.goal);
        let rest = &mut self.page.get_mut()[start as usize..end as usize];
        let mut out = codec::Writer::new(rest);
        out.byte(codec::STREAM | u8::from(from != 0) << 2).ok()?;
        out.varint(id.into()).ok()?;
        if from != 0 {
            out.varint(codec::Varint::most(from)).ok()?;
        }
        let head = out.at() + 2;
        let room = rest.get_mut(head..).filter(|room| room.len() >= most)?;
        self.tail = Tail::Lent(head as u16, Worth::Keeps);
        Some(room)
    }

    pub(super) fn has_room(&self, size: usize) -> bool {
        usize::from(self.room.limit - self.spot.frames.end) >= Self::HEAD + size
    }

    pub(super) fn datagram(&mut self, size: usize) -> Option<&mut [u8]> {
        use crate::codec::DATAGRAM;
        let (start, end) = (self.spot.frames.end, self.room.limit);
        let rest = &mut self.page.get_mut()[start as usize..end as usize];
        let (head, room) = rest.split_at_mut_checked(Self::HEAD)?;
        let room = room.get_mut(..size)?;
        head[0] = DATAGRAM;
        self.tail = Tail::Lent(Self::HEAD as u16, Worth::Once);
        Some(room)
    }

    pub(super) fn recall(&mut self, count: usize) -> &[u8] {
        let Tail::Lent(head, _) = self.tail else {
            return &[];
        };
        self.tail = Tail::Done;
        let at = usize::from(self.spot.frames.end + head);
        &self.page.get_mut()[at..][..count]
    }

    /// ends the frame after `count` bytes
    fn close(&mut self, count: usize, fin: bool) {
        if let Tail::Lent(head, worth) = self.tail
            && let start = usize::from(self.spot.frames.end)
            && let [kind, .., high, low] = &mut self.page.get_mut()[start..][..usize::from(head)]
        {
            *kind |= u8::from(fin);
            [*high, *low] = length(count);
            self.grow(usize::from(head) + count, worth);
        }
    }

    pub(super) fn settle(&mut self, count: usize) {
        self.close(count, false);
        self.room.goal = self.room.goal.max(self.spot.frames.end);
    }

    pub(super) fn sent(&mut self, id: stream::Id, count: usize, fin: bool) {
        let start = self.spot.frames.end;
        self.close(count, fin);
        self.tail = Tail::Stream(id, start);
    }

    pub(super) fn ack(&mut self, seen: &mut path::Seen, now: timer::Tick) -> u64 {
        let most = self.room.most.max(self.spot.frames.end);
        let rest = self.spot.frames.end as usize..most as usize;
        let mut out = codec::Writer::new(&mut self.page.get_mut()[rest]);
        let next = seen.write(&mut out, now);
        let count = out.at() as u16;
        self.spot.frames.end += count;
        next.unwrap_or(0)
    }

    pub(super) fn seal(&mut self, number: u64, keys: &mut tls::Keys) -> Result<usize, codec::Code> {
        let base = usize::from(self.spot.base);
        let body = usize::from(self.spot.frames.start);
        let end = usize::from(self.spot.frames.end);
        self.spot.frames.end = self.room.end(&self.spot);
        let full = usize::from(self.spot.frames.end);
        let page = self.page.get_mut();
        if end < full {
            page[end..full].fill(0);
        }
        page[body - packet::NUMBER..body].copy_from_slice(&(number as u32).to_be_bytes());
        let end = full + packet::TAG;
        keys.seal(number, &mut page[base..end], body - base)?;
        Ok(end)
    }
}

/// writes type, ID and offset of a STREAM frame
fn head([kind, place @ ..]: &mut [u8; Open::FRONT], id: stream::Id, from: u64) -> Option<usize> {
    let (word, count) = codec::Varint::from(id).word();
    *place.first_chunk_mut()? = word;
    if from == 0 {
        *kind = codec::STREAM;
        return Some(1 + count);
    }
    let (word, more) = codec::Varint::most(from).word();
    *kind = codec::STREAM | 4;
    *place[count..].first_chunk_mut()? = word;
    Some(1 + count + more)
}

/// a length as a two-byte varint
const fn length(count: usize) -> [u8; 2] {
    const {
        use crate::path::Width;
        assert!(Width::MOST < 1 << 14)
    }
    (1 << 14 | count as u16).to_be_bytes()
}
