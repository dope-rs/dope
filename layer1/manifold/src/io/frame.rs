use crate::io;

/// one frame of a layered protocol, `HEAD` and `TAIL` bytes around its output
pub struct Frame<const HEAD: usize, const TAIL: usize> {
    pub(super) open: u32,
    pub(super) most: u32,
    pub(super) ended: bool,
    pub(super) fin: bool,
    pub(super) start: u32,
    pub(super) end: u32,
}

const fn bound(count: usize) -> u32 {
    if count > u32::MAX as usize {
        u32::MAX
    } else {
        count as u32
    }
}

impl<const HEAD: usize, const TAIL: usize> Frame<HEAD, TAIL> {
    pub const fn new(open: usize, most: usize, ended: bool) -> Self {
        Self {
            open: bound(open),
            most: bound(most),
            ended,
            fin: false,
            start: 0,
            end: 0,
        }
    }

    pub fn io<'a, 'd, I: io::Io<'d>>(
        &'a mut self,
        wire: &'a mut I,
        to: I::Peer,
    ) -> Option<io::Within<'a, I, I::Peer, HEAD, TAIL>> {
        let (input, space) = wire.split(to);
        input.within(&mut self.start, self.open)?;
        let room = space.left().saturating_sub(HEAD + TAIL);
        self.most = self.most.min(bound(room));
        Some(io::Within {
            wire,
            to,
            frame: self,
        })
    }

    /// the written frame: head, body, tail; `None` if nothing was written
    pub fn seal<'a, 'd, I: io::Io<'d>>(
        &mut self,
        wire: &'a mut I,
        to: I::Peer,
    ) -> Option<(&'a mut [u8; HEAD], &'a mut [u8], &'a mut [u8; TAIL])> {
        if self.end == 0 {
            return None;
        }
        let size = HEAD + self.end as usize + TAIL;
        let bytes = wire.split(to).1.cut(size).ok()?;
        self.end = 0;
        let (head, rest) = bytes.split_first_chunk_mut()?;
        let (body, tail) = rest.split_last_chunk_mut()?;
        Some((head, body, tail))
    }

    /// whether the inner side called `fin`
    pub const fn is_fin(&self) -> bool {
        self.fin
    }

    pub fn close<'d, I: io::Io<'d>>(self, wire: &mut I, to: I::Peer) -> usize {
        let count = self.start as usize;
        if count == 0 {
            return 0;
        }
        wire.split(to).0.take(count).map_or(0, |bytes| bytes.len())
    }
}
