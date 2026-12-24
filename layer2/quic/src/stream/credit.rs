use crate::{codec, stream};

/// connection flow control, both directions (RFC 9000, 4.1)
#[derive(Debug)]
pub(crate) struct Credit {
    window: u32,
    limit: u64,
    heard: u64,
    taken: u64,
    due: u64,
    pub(crate) cap: stream::Cap,
}

pub(super) fn grant(limit: &mut u64, taken: u64, window: u32) -> Option<u64> {
    use crate::codec::Varint;
    let next = Varint::most(taken + u64::from(window)).get();
    if next > *limit && next - *limit >= u64::from(window / 2) {
        *limit = next;
        Some(next)
    } else {
        None
    }
}

impl Credit {
    pub(crate) const fn new(window: u32) -> Self {
        Self {
            window,
            limit: window as u64,
            heard: 0,
            taken: 0,
            due: Self::due(window as u64, window),
            cap: stream::Cap::new(0),
        }
    }

    pub(crate) fn hear(&mut self, count: u64) -> Result<(), codec::Code> {
        if count > self.limit - self.heard {
            return Err(codec::Code::Flow);
        }
        self.heard += count;
        Ok(())
    }

    const fn due(limit: u64, window: u32) -> u64 {
        limit - (window - window / 2) as u64
    }

    pub(crate) fn take(&mut self, count: u64) -> Option<u64> {
        self.taken += count;
        if self.taken < self.due {
            return None;
        }
        self.grant()
    }

    #[cold]
    fn grant(&mut self) -> Option<u64> {
        let limit = grant(&mut self.limit, self.taken, self.window)?;
        self.due = Self::due(limit, self.window);
        Some(limit)
    }
}
