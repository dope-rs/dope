/// the output buffer
pub struct Output {
    pub bytes: Box<[u8]>,
    /// bytes written
    pub end: u32,
    /// whether our side has ended
    pub fin: bool,
}

impl Output {
    pub(super) fn new(size: usize) -> Self {
        Self {
            bytes: vec![0; size].into_boxed_slice(),
            end: 0,
            fin: false,
        }
    }

    /// takes up to `most` bytes from the front
    pub fn send(&mut self, most: usize) -> Vec<u8> {
        let end = self.end as usize;
        let count = most.min(end);
        let sent = self.bytes[..count].to_vec();
        self.bytes.copy_within(count..end, 0);
        self.end -= count as u32;
        sent
    }
}
