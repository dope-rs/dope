use std::collections;

/// a stream reassembled from its pieces
#[derive(Debug, Default)]
pub(crate) struct Parts {
    ready: Vec<u8>,
    later: collections::BTreeMap<usize, Vec<u8>>,
    end: Option<usize>,
}

impl Parts {
    pub(crate) fn hear(&mut self, offset: u64, bytes: &[u8], fin: bool) {
        let at = offset as usize;
        if let Some(ready) = self.ready.get(at..) {
            let count = ready.len().min(bytes.len());
            assert_eq!(ready[..count], bytes[..count], "two bytes for one place");
        }
        if fin {
            let stop = at + bytes.len();
            assert!(self.end.is_none_or(|end| end == stop), "two ends");
            self.end = Some(stop);
        }
        let part = self.later.entry(at).or_default();
        if part.len() < bytes.len() {
            *part = bytes.to_vec();
        }
        while let Some(part) = self.later.first_entry()
            && *part.key() <= self.ready.len()
        {
            let (start, part) = part.remove_entry();
            let more = part.get(self.ready.len() - start..).unwrap_or_default();
            self.ready.extend_from_slice(more);
        }
    }

    /// all bytes up to the first gap
    pub(crate) fn front(&self) -> &[u8] {
        &self.ready
    }

    pub(crate) fn is_whole(&self) -> bool {
        self.end == Some(self.ready.len())
    }
}
