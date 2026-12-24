pub struct Input<'a> {
    bytes: &'a mut [u8],
    start: &'a mut u32,
    pub(super) from: u32,
}

impl<'a> Input<'a> {
    pub const fn new(bytes: &'a mut [u8], start: &'a mut u32) -> Self {
        Self {
            bytes,
            start,
            from: 0,
        }
    }

    pub fn within(self, start: &'a mut u32, open: u32) -> Option<Self> {
        if *start > open || open as usize > self.bytes.len() {
            return None;
        }
        Some(self.open(start, open))
    }

    pub(super) fn open(self, start: &'a mut u32, open: u32) -> Self {
        Self {
            from: self.at(),
            bytes: &mut self.bytes[*start as usize..open as usize],
            start,
        }
    }

    pub(crate) const fn at(&self) -> u32 {
        self.from + *self.start
    }

    pub const fn bytes(&self) -> &[u8] {
        self.bytes
    }

    pub const fn get_mut(&mut self) -> &mut [u8] {
        self.bytes
    }

    pub const fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn take(&mut self, count: usize) -> Option<&'a mut [u8]> {
        use std::mem::take;
        if count > self.bytes.len() {
            return None;
        }
        let (head, tail) = take(&mut self.bytes).split_at_mut(count);
        self.bytes = tail;
        *self.start += count as u32;
        Some(head)
    }
}
