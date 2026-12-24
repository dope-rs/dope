use crate::codec;
use dope_sys::ring;

/// a cursor over a fixed buffer
#[derive(Debug)]
pub(crate) struct Writer<'a> {
    bytes: &'a mut [u8],
    at: usize,
}

impl<'a> Writer<'a> {
    pub(crate) const fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    pub(crate) const fn at(&self) -> usize {
        self.at
    }

    pub(crate) const fn room(&self) -> usize {
        self.bytes.len() - self.at
    }

    pub(crate) fn cut(&mut self, at: usize) {
        self.at = self.at.min(at);
    }

    pub(crate) fn patch(&mut self, at: usize, byte: u8) {
        self.bytes[at] = byte;
    }

    pub(crate) fn put(&mut self, bytes: &[u8]) -> Result<(), ring::Full> {
        let part = self.bytes[self.at..]
            .get_mut(..bytes.len())
            .ok_or(ring::Full)?;
        part.copy_from_slice(bytes);
        self.at += bytes.len();
        Ok(())
    }

    pub(crate) fn byte(&mut self, byte: u8) -> Result<(), ring::Full> {
        *self.bytes.get_mut(self.at).ok_or(ring::Full)? = byte;
        self.at += 1;
        Ok(())
    }

    pub(crate) fn varint(&mut self, value: codec::Varint) -> Result<(), ring::Full> {
        if value.get() < 0x40 {
            return self.byte(value.get() as u8);
        }
        let (word, size) = value.word();
        let Some(room) = self.bytes[self.at..].first_chunk_mut() else {
            return self.put(&word[..size]);
        };
        *room = word;
        self.at += size;
        Ok(())
    }

    pub(crate) fn block(&mut self, bytes: &[u8]) -> Result<(), ring::Full> {
        let count = codec::Varint::from(bytes.len() as u32);
        let (word, size) = count.word();
        let len = size + bytes.len();
        let block = self.bytes[self.at..].get_mut(..len).ok_or(ring::Full)?;
        let (head, body) = block.split_at_mut(size);
        head.copy_from_slice(&word[..size]);
        body.copy_from_slice(bytes);
        self.at += len;
        Ok(())
    }
}
