use crate::{codec, stream};

const EMPTY: u64 = u64::MAX;
const HELD: u64 = 1 << 63;

#[derive(Debug)]
struct Window {
    next: [u64; 2],
    ours: u64,
    peer: u64,
    total: u64,
    half: u16,
}

impl Window {
    fn new(count: u16) -> Self {
        Self {
            next: [0; 2],
            ours: 0,
            peer: count.into(),
            total: count.into(),
            half: count / 2,
        }
    }
}

/// open streams by slot, and the stream limits (RFC 9000, 4.6)
#[derive(Debug)]
pub(crate) struct Table<S: ?Sized> {
    side: stream::Side,
    windows: [Window; 2],
    slots: S,
}

impl<const N: usize> Table<[u64; N]> {
    pub(crate) fn new(side: stream::Side, bi: u16, uni: u16) -> Self {
        const { assert!(N > 0 && N <= 128) };
        Self {
            side,
            windows: [Window::new(bi), Window::new(uni)],
            slots: [EMPTY; N],
        }
    }
}

impl<S: AsRef<[u64]> + AsMut<[u64]> + ?Sized> Table<S> {
    pub(crate) fn find(&self, id: stream::Id) -> Option<usize> {
        let slots = self.slots.as_ref();
        slots.iter().position(|&slot| slot == u64::from(id))
    }

    pub(crate) fn hear(
        &mut self,
        id: stream::Id,
        sends: bool,
    ) -> Result<stream::Heard, codec::Code> {
        let ours = id.side() == self.side;
        if id.dir() == stream::Dir::Uni && sends == ours {
            return Err(codec::Code::State);
        }
        let window = &self.windows[id.dir() as usize];
        let next = window.next[id.side() as usize];
        if id.index() < next {
            return Ok(self
                .find(id)
                .map_or(stream::Heard::Old, stream::Heard::Slot));
        }
        if ours {
            return Err(codec::Code::State);
        }
        if id.index() >= window.peer {
            return Err(codec::Code::Streams);
        }
        Ok(stream::Heard::New(next))
    }

    pub(crate) fn first(&mut self, id: stream::Id) -> Option<stream::First<'_>> {
        let window = &mut self.windows[id.dir() as usize];
        let next = &mut window.next[id.side() as usize];
        let is_next = id.side() != self.side && id.index() == *next && *next < window.peer;
        is_next.then_some(stream::First {
            next,
            total: &mut window.total,
            slots: self.slots.as_mut(),
            id,
        })
    }

    pub(crate) fn next(&self, dir: stream::Dir, blank: u32) -> Option<stream::Id> {
        let window = &self.windows[dir as usize];
        let index = window.next[self.side as usize];
        let peer = self.side as usize ^ 1;
        let owed = |window: &Window| window.peer - window.next[peer];
        let owed: u64 = self.windows.iter().map(owed).sum();
        if index >= window.ours || u64::from(blank) <= owed {
            return None;
        }
        stream::Id::new(self.side, dir, index)
    }

    pub(crate) const fn peer(&self, dir: stream::Dir) -> u64 {
        self.windows[dir as usize].peer
    }

    pub(crate) fn put(&mut self, id: stream::Id, at: usize) {
        self.slots.as_mut()[at] = id.into();
        self.windows[id.dir() as usize].next[id.side() as usize] = id.index() + 1;
    }

    pub(crate) fn hold(&mut self, at: usize) {
        self.slots.as_mut()[at] |= HELD;
    }

    pub(crate) fn held(&self, at: usize) -> Option<stream::Id> {
        codec::Varint::new(*self.slots.as_ref().get(at)? ^ HELD).map(stream::Id::from)
    }

    pub(crate) fn free(&mut self, at: usize) -> Option<stream::Id> {
        use std::mem::replace;
        let slot = replace(self.slots.as_mut().get_mut(at)?, EMPTY);
        let id = stream::Id::from(codec::Varint::new(slot & !HELD)?);
        if id.side() != self.side {
            self.windows[id.dir() as usize].total += 1;
        }
        Some(id)
    }

    /// whether nobody asks or answers: no bidirectional stream is open
    pub(crate) fn is_idle(&self) -> bool {
        self.slots.as_ref().iter().all(|&slot| {
            let id = codec::Varint::new(slot & !HELD).map(stream::Id::from);
            slot == EMPTY || id.is_some_and(|id| id.dir() == stream::Dir::Uni)
        })
    }

    pub(crate) fn id(&self, at: usize) -> Option<stream::Id> {
        codec::Varint::new(*self.slots.as_ref().get(at)?).map(stream::Id::from)
    }

    pub(crate) fn raise(&mut self, dir: stream::Dir, limit: u64) {
        let window = &mut self.windows[dir as usize];
        if limit > window.ours {
            window.ours = limit;
        }
    }

    pub(crate) fn grant(&mut self, dir: stream::Dir) -> Option<u64> {
        let window = &mut self.windows[dir as usize];
        let half = u64::from(window.half);
        let limit = window.total.min(stream::Id::MOST);
        let more = limit - window.peer;
        let left = window.peer - window.next[self.side as usize ^ 1];
        if more == 0 || left != 0 && (left > half || more < half / 4) {
            return None;
        }
        window.peer = limit;
        Some(limit)
    }
}
