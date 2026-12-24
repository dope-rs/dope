use crate::{codec, stream};
use dope::timer;
use dope_manifold::conn;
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

/// the place of the stream pays for this and the first KB; all else has loans
#[derive(Debug)]
struct Kept {
    ready: conn::Kept,
    parts: Vec<Part>,
    /// for the table of parts
    loan: Option<conn::Loan>,
    /// time `ready` last grew
    landed: timer::Tick,
}

/// bytes behind a gap, counted from the first one that is not read
#[derive(Debug)]
struct Part {
    start: usize,
    bytes: conn::Kept,
}

impl Part {
    fn end(&self) -> usize {
        self.start + self.bytes.len()
    }
}

const _: () = assert!(size_of::<Kept>() <= 128);

impl Kept {
    const PARTS: usize = 8;
    const TABLE: u32 = (Self::PARTS * size_of::<Part>()) as u32;

    const fn new(landed: timer::Tick) -> Self {
        Self {
            ready: conn::Kept::new(),
            parts: Vec::new(),
            loan: None,
            landed,
        }
    }

    fn is_empty(&self) -> bool {
        self.ready.is_empty() && self.parts.is_empty()
    }

    fn put<'w>(
        &mut self,
        start: usize,
        bytes: &'w [u8],
        (came, seen): stream::Came<'_, 'w, '_>,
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
                    let piece = &bytes[pos - start..next - start];
                    part.bytes.push(seen, came, piece);
                    at += 1;
                }
                pos = part.end();
                continue;
            }
            let piece = &bytes[pos - start..next - start];
            if pos == self.ready.len() {
                self.ready.push(seen, came, piece);
                while let Some(part) = self.parts.first()
                    && part.start == self.ready.len()
                {
                    let part = self.parts.remove(0);
                    self.ready.join(seen, part.bytes);
                }
                pos = self.ready.len();
                continue;
            }
            if self.parts.len() == Self::PARTS {
                return Err(ring::Full);
            }
            if self.parts.capacity() == 0 {
                self.parts.reserve_exact(Self::PARTS);
                self.loan = Some(seen.pass.purse.earn(seen.row, Self::TABLE, seen.now));
            }
            let bytes = conn::Kept::apart(seen, came, piece);
            self.parts.insert(at, Part { start: pos, bytes });
            pos = next;
        }
        Ok(grows)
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
    pub(crate) fn whole<'w>(
        bytes: &'w [u8],
        count: usize,
        window: u32,
        came: stream::Came<'_, 'w, '_>,
    ) -> Self {
        let mut come = Self::new(window);
        come.high = bytes.len() as u64;
        come.end = Some(come.high);
        come.take(count, Some((bytes, came)));
        come
    }

    fn ready(&self) -> usize {
        let kept = self.kept.as_ref();
        kept.map_or(0, |kept| kept.ready.len())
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

    /// keeps what cannot be read yet; `Full` if it has too many gaps, then it has to come again
    pub(crate) fn keep<'w>(
        &mut self,
        offset: u64,
        bytes: &'w [u8],
        came: stream::Came<'_, 'w, '_>,
    ) -> Result<bool, ring::Full> {
        if bytes.is_empty() {
            return Ok(false);
        }
        let front = self.ready();
        let seen = came.1;
        let new = || Box::new(Kept::new(seen.now));
        let kept = self.kept.get_or_insert_with(new);
        let start = (offset.saturating_sub(self.base) as usize).max(front);
        let old = (self.base + start as u64 - offset) as usize;
        let more = bytes.get(old..).unwrap_or_default();
        let result = kept.put(start, more, came);
        if kept.ready.len() != front {
            kept.landed = seen.now;
        }
        if kept.is_empty() {
            self.kept = None;
        }
        result
    }

    /// when the ready bytes last grew, `None` if there are none
    pub(crate) fn landed(&self) -> Option<timer::Tick> {
        let kept = self.kept.as_ref()?;
        (!kept.ready.is_empty()).then_some(kept.landed)
    }

    pub(crate) fn front(&mut self) -> &mut [u8] {
        match &mut self.kept {
            Some(kept) => kept.ready.as_mut(),
            None => &mut [],
        }
    }

    /// consumes `count` bytes, of the `lent` ones if some have just come, and keeps the rest of those
    pub(crate) fn take<'w>(
        &mut self,
        count: usize,
        lent: Option<(&'w [u8], stream::Came<'_, 'w, '_>)>,
    ) {
        self.base += count as u64;
        if let Some((bytes, (came, seen))) = lent {
            if count < bytes.len() {
                let mut kept = Kept::new(seen.now);
                kept.ready.push(seen, came, &bytes[count..]);
                self.kept = Some(Box::new(kept));
            }
        } else if let Some(kept) = &mut self.kept {
            kept.ready.leave(count);
            for part in &mut kept.parts {
                part.start -= count;
            }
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

    /// whether bytes wait here to be read, or for others in front of them
    pub(crate) const fn is_kept(&self) -> bool {
        self.kept.is_some()
    }
}
