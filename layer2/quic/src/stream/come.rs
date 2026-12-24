use crate::{codec, stream};
use dope::timer;
use dope_sys::ring;

/// receiving side of a stream, reorders data (RFC 9000, 3.2)
#[derive(Debug)]
pub(crate) struct Come {
    base: u64,
    high: u64,
    end: Option<u64>,
    limit: u64,
    deaf: bool,
    kept: Option<Box<Kept>>,
}

#[derive(Debug)]
struct Kept {
    ready: Vec<u8>,
    /// bytes of `ready` already read
    gone: usize,
    parts: Vec<Part>,
    /// time `ready` last grew
    landed: timer::Tick,
}

#[derive(Debug)]
struct Part {
    start: usize,
    bytes: Vec<u8>,
}

impl Part {
    const COST: usize = 64;

    const fn end(&self) -> usize {
        self.start + self.bytes.len()
    }

    const fn held(&self) -> usize {
        self.bytes.capacity() + Self::COST
    }
}

/// grows by doubling, up to the window
fn grow(
    bytes: &mut Vec<u8>,
    more: &[u8],
    (room, window): (&mut usize, usize),
) -> Result<(), ring::Full> {
    let size = bytes.capacity();
    let need = bytes.len() + more.len();
    if need > size {
        let most = size.saturating_add(*room);
        if need > most {
            return Err(ring::Full);
        }
        let next = need.max((2 * size).min(window));
        bytes.reserve_exact(next.min(most) - bytes.len());
        *room = most.saturating_sub(bytes.capacity());
    }
    bytes.extend_from_slice(more);
    Ok(())
}

impl Kept {
    const PARTS: usize = 8;

    const fn new(ready: Vec<u8>, landed: timer::Tick) -> Self {
        Self {
            ready,
            gone: 0,
            parts: Vec::new(),
            landed,
        }
    }

    const fn is_empty(&self) -> bool {
        self.ready.len() == self.gone && self.parts.is_empty()
    }

    fn held(&self) -> usize {
        self.ready.capacity() + self.parts.iter().map(Part::held).sum::<usize>()
    }

    /// drops read bytes once the buffer has no room left
    fn pack(&mut self, more: usize) {
        let later: usize = self.parts.iter().map(|part| part.bytes.len()).sum();
        if self.gone != 0 && self.ready.len() + later + more > self.ready.capacity() {
            self.ready.drain(..self.gone);
            for part in &mut self.parts {
                part.start -= self.gone;
            }
            self.gone = 0;
        }
    }

    fn put(
        &mut self,
        start: usize,
        bytes: &[u8],
        (mut room, window): (usize, usize),
    ) -> Result<bool, ring::Full> {
        let end = start + bytes.len();
        let grows = start == self.ready.len();
        let mut at = self.parts.partition_point(|part| part.end() < start);
        let mut pos = start;
        while pos < end {
            let is_near = self.parts.get(at).is_some_and(|part| part.start <= pos);
            let after = self.parts.get(at + usize::from(is_near));
            let next = after.map_or(end, |part| part.start.min(end));
            if is_near {
                let part = &mut self.parts[at];
                if part.end() == pos {
                    grow(
                        &mut part.bytes,
                        &bytes[pos - start..next - start],
                        (&mut room, window),
                    )?;
                    at += 1;
                }
                pos = part.end();
                continue;
            }
            let piece = &bytes[pos - start..next - start];
            if pos == self.ready.len() {
                grow(&mut self.ready, piece, (&mut room, window))?;
                self.join(window)?;
                pos = self.ready.len();
                continue;
            }
            if self.parts.len() == Self::PARTS || piece.len() + Part::COST > room {
                return Err(ring::Full);
            }
            let bytes = piece.to_vec();
            let part = Part { start: pos, bytes };
            room = room.saturating_sub(part.held());
            self.parts.insert(at, part);
            pos = next;
        }
        Ok(grows)
    }

    fn join(&mut self, window: usize) -> Result<(), ring::Full> {
        while let Some(part) = self.parts.first()
            && part.start == self.ready.len()
        {
            let mut room = part.bytes.capacity();
            grow(&mut self.ready, &part.bytes, (&mut room, window))?;
            self.parts.remove(0);
        }
        Ok(())
    }
}

impl Come {
    pub(crate) const fn new(window: u32) -> Self {
        Self {
            base: 0,
            high: 0,
            end: None,
            limit: window as u64,
            deaf: false,
            kept: None,
        }
    }

    /// a complete stream with `count` bytes read
    pub(crate) fn whole(bytes: &[u8], count: usize, window: u32, now: timer::Tick) -> Self {
        let mut come = Self::new(window);
        come.high = bytes.len() as u64;
        come.end = Some(come.high);
        come.take(count, Some((bytes, now)));
        come
    }

    fn ready(&self) -> usize {
        let kept = self.kept.as_ref();
        kept.map_or(0, |kept| kept.ready.len() - kept.gone)
    }

    pub(crate) fn hear(
        &mut self,
        offset: codec::Varint,
        bytes: &[u8],
        fin: bool,
    ) -> Result<(stream::News, u64), codec::Code> {
        let offset = offset.get();
        let stop = offset + bytes.len() as u64;
        if self.end.is_some_and(|end| stop > end) || fin && stop < self.high {
            return Err(codec::Code::Size);
        }
        if stop > self.limit {
            return Err(codec::Code::Flow);
        }
        let fresh = fin && self.end.is_none();
        if fresh {
            self.end = Some(stop);
        }
        let old = self.high;
        self.high = old.max(stop);
        let charge = self.high - old;
        if self.deaf {
            self.base = self.high;
            return Ok((stream::News::Old, charge));
        }
        let front = self.base + self.ready() as u64;
        let news = if stop <= front && !fresh {
            stream::News::Old
        } else if stop == front || offset <= front && self.kept.is_none() {
            stream::News::Next {
                skip: (front - offset) as usize,
            }
        } else {
            stream::News::Later
        };
        Ok((news, charge))
    }

    pub(crate) fn keep(
        &mut self,
        offset: u64,
        bytes: &[u8],
        room: usize,
        now: timer::Tick,
    ) -> Result<bool, ring::Full> {
        if bytes.is_empty() {
            return Ok(false);
        }
        let front = self.ready();
        let new = || Box::new(Kept::new(Vec::new(), now));
        let kept = self.kept.get_or_insert_with(new);
        kept.pack(bytes.len());
        let start = (offset.saturating_sub(self.base) as usize).max(front);
        let old = (self.base + start as u64 - offset) as usize;
        let more = bytes.get(old..).unwrap_or_default();
        let window = (self.limit - self.base) as usize;
        let result = kept.put(kept.gone + start, more, (room, window));
        if kept.ready.len() - kept.gone != front {
            kept.landed = now;
        }
        if kept.is_empty() {
            self.kept = None;
        }
        result
    }

    /// when the ready bytes last grew, `None` if there are none
    pub(crate) fn landed(&self) -> Option<timer::Tick> {
        let kept = self.kept.as_ref()?;
        (kept.ready.len() != kept.gone).then_some(kept.landed)
    }

    pub(crate) fn front(&mut self) -> &mut [u8] {
        match &mut self.kept {
            Some(kept) => &mut kept.ready[kept.gone..],
            None => &mut [],
        }
    }

    /// consumes `count` bytes, keeps the unread rest of `lent`
    pub(crate) fn take(&mut self, count: usize, lent: Option<(&[u8], timer::Tick)>) {
        self.base += count as u64;
        if let Some((bytes, now)) = lent {
            if count < bytes.len() {
                self.kept = Some(Box::new(Kept::new(bytes[count..].to_vec(), now)));
            }
        } else if let Some(kept) = &mut self.kept {
            kept.gone += count;
            if kept.is_empty() {
                self.kept = None;
            }
        }
    }

    pub(crate) fn is_ended(&self, lent: usize) -> bool {
        !self.deaf && self.end == Some(self.base + (self.ready() + lent) as u64)
    }

    pub(crate) fn is_over(&self) -> bool {
        self.end == Some(self.base)
    }

    pub(crate) fn grant(&mut self, window: u32) -> Option<u64> {
        use crate::stream::credit::grant;
        if self.deaf || self.end.is_some() || self.is_mute() {
            return None;
        }
        grant(&mut self.limit, self.base, window)
    }

    pub(crate) fn reset(&mut self, size: codec::Varint) -> Result<(u64, u64), codec::Code> {
        let base = self.base;
        let (_, charge) = self.hear(size, &[], true)?;
        self.quit();
        Ok((charge, self.base - base))
    }

    pub(crate) const fn is_mute(&self) -> bool {
        self.limit == 0
    }

    pub(crate) const fn is_deaf(&self) -> bool {
        self.deaf
    }

    pub(crate) fn quit(&mut self) -> u64 {
        let count = self.high - self.base;
        self.deaf = true;
        self.base = self.high;
        self.kept = None;
        count
    }

    pub(crate) fn held(&self) -> usize {
        self.kept.as_ref().map_or(0, |kept| kept.held())
    }
}
