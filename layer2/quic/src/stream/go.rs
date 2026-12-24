use crate::stream;
use o3::data::bytes;

/// sending side of a stream (RFC 9000, 3.1)
#[derive(Debug)]
pub(crate) struct Go {
    pub(crate) cap: stream::Cap,
    kept: Option<bytes::Rest<Vec<u8>>>,
    end: stream::End,
}

impl Go {
    pub(crate) const fn new(limit: Option<u64>) -> Self {
        let (limit, end) = match limit {
            Some(limit) => (limit, stream::End::Open),
            None => (0, stream::End::Over),
        };
        Self {
            cap: stream::Cap::new(limit),
            kept: None,
            end,
        }
    }

    pub(crate) const fn sent(&self) -> u64 {
        self.cap.spent
    }

    pub(crate) fn free(&self) -> u64 {
        if self.end == stream::End::Open && !self.is_behind() {
            self.cap.left()
        } else {
            0
        }
    }

    pub(crate) fn pass(&mut self, count: usize, fin: bool) {
        self.cap.spend(count as u64);
        if fin {
            self.end = stream::End::Over;
        }
    }

    pub(crate) fn keep(&mut self, bytes: &[u8]) {
        self.kept.get_or_insert_default().put(bytes);
    }

    /// buffered bytes must go first
    pub(crate) const fn is_behind(&self) -> bool {
        self.kept.is_some()
    }

    pub(crate) fn pull(&mut self) -> bytes::Rest<Vec<u8>> {
        use std::mem::take;
        self.kept.as_mut().map(take).unwrap_or_default()
    }

    /// returns the buffer after `count` bytes were sent
    pub(crate) fn back(&mut self, mut rest: bytes::Rest<Vec<u8>>, count: usize) {
        rest.take(count);
        if rest.as_ref().is_empty() {
            self.kept = None;
        } else if let Some(kept) = &mut self.kept {
            *kept = rest;
        }
    }

    pub(crate) fn last(&mut self) {
        self.end = stream::End::Last;
    }

    pub(crate) fn held(&self) -> usize {
        self.kept.as_ref().map_or(0, |kept| kept.capacity())
    }

    pub(crate) fn cut(&mut self, number: u64) -> u64 {
        self.kept = None;
        self.end = stream::End::Cut(number);
        self.cap.spent
    }

    pub(crate) const fn end(&self) -> stream::End {
        self.end
    }

    pub(crate) fn blocked(&mut self) -> Option<u64> {
        match self.end {
            stream::End::Over | stream::End::Cut(_) => None,
            stream::End::Open | stream::End::Last => self.cap.blocked(),
        }
    }
}
