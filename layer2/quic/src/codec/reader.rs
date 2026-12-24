use crate::codec;

/// a cursor over received bytes
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reader<'a>(pub(super) &'a [u8]);

impl<'a> Reader<'a> {
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub const fn left(&self) -> usize {
        self.0.len()
    }

    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<&'a [u8; N], codec::Short> {
        let (bytes, rest) = self.0.split_first_chunk().ok_or(codec::Short)?;
        self.0 = rest;
        Ok(bytes)
    }

    pub fn byte(&mut self) -> Result<u8, codec::Short> {
        self.0.split_off_first().copied().ok_or(codec::Short)
    }

    pub fn take(&mut self, count: u64) -> Result<&'a [u8], codec::Short> {
        let (bytes, rest) = self
            .0
            .split_at_checked(count as usize)
            .ok_or(codec::Short)?;
        self.0 = rest;
        Ok(bytes)
    }

    pub fn rest(&mut self) -> &'a [u8] {
        use std::mem::take;
        take(&mut self.0)
    }

    pub(crate) fn zeros(&mut self) -> usize {
        use o3::data::bytes::scan::Class;
        let (zeros, rest) = Class::<1, true>::cut(self.0);
        self.0 = rest;
        zeros.len()
    }

    pub fn varint(&mut self) -> Result<codec::Varint, codec::Short> {
        match self.0 {
            [first @ ..0x40, rest @ ..] => {
                self.0 = rest;
                Ok((*first).into())
            }
            [first, ..] => self.long(1 << (first >> 6)),
            [] => Err(codec::Short),
        }
    }

    fn long(&mut self, size: usize) -> Result<codec::Varint, codec::Short> {
        let (word, rest) = match self.0.first_chunk() {
            Some(word) => (*word, &self.0[size..]),
            None => {
                let (bytes, rest) = self.0.split_at_checked(size).ok_or(codec::Short)?;
                let mut word = [0; 8];
                word[..size].copy_from_slice(bytes);
                (word, rest)
            }
        };
        self.0 = rest;
        Ok(codec::Varint::read(word, size))
    }

    pub fn block(&mut self) -> Result<&'a [u8], codec::Short> {
        let count = self.varint()?;
        self.take(count.get())
    }
}
