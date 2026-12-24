/// the input buffer
pub struct Input {
    pub(super) bytes: Vec<u8>,
    /// bytes that turns have read
    pub taken: u32,
    /// whether the peer has ended its side
    pub ended: bool,
}

impl Input {
    pub(super) fn new(size: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(size),
            taken: 0,
            ended: false,
        }
    }

    /// bytes not consumed yet
    pub fn left(&self) -> &[u8] {
        &self.bytes[self.taken as usize..]
    }

    /// adds bytes, which must fit
    pub fn land(&mut self, bytes: &[u8]) {
        use std::mem::take;
        self.bytes.drain(..take(&mut self.taken) as usize);
        assert!(self.bytes.len() + bytes.len() <= self.bytes.capacity());
        self.bytes.extend(bytes);
    }
}
