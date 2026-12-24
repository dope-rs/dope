use std::{cell, marker};

/// what has come and nobody has read
pub struct Input<'w> {
    bytes: &'w mut [u8],
    at: u32,
    /// whatever lives exactly so long came with it
    came: marker::PhantomData<cell::Cell<&'w ()>>,
}

impl<'w> Input<'w> {
    /// `at`: how far the page of `bytes` is read
    pub const fn new(bytes: &'w mut [u8], at: u32) -> Self {
        Self {
            bytes,
            at,
            came: marker::PhantomData,
        }
    }

    /// where it begins in the page of its row
    pub const fn at(&self) -> u32 {
        self.at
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

    /// all of it, for a layer above; `take` afterwards what that has read
    pub const fn lend(&mut self) -> Input<'_> {
        Input::new(self.bytes, self.at)
    }

    /// the same with its first `open` bytes
    pub fn front(&mut self, open: usize) -> Option<Input<'_>> {
        let bytes = self.bytes.get_mut(..open)?;
        Some(Input::new(bytes, self.at))
    }

    #[inline(always)]
    pub fn take(&mut self, count: usize) -> Option<&'w mut [u8]> {
        let part = self.bytes.split_off_mut(..count)?;
        self.at += count as u32;
        Some(part)
    }
}
