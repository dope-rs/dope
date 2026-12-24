use o3::proof::region;
use std::{
    hash::{self, Hasher as _},
    marker,
};

/// SipHash with `C` rounds for each word and `D` at the end
#[derive(Clone, Copy)]
pub struct Sip<const C: usize, const D: usize> {
    length: usize,
    state: [u64; 4],
    tail: u64,
    home: marker::PhantomData<region::Inborn>,
}

impl<const C: usize, const D: usize> Sip<C, D> {
    pub(super) const fn new(state: [u64; 4]) -> Self {
        Self {
            length: 0,
            state,
            tail: 0,
            home: marker::PhantomData,
        }
    }

    fn round(state: &mut [u64; 4]) {
        let [v0, v1, v2, v3] = state;
        *v0 = v0.wrapping_add(*v1);
        *v1 = v1.rotate_left(13) ^ *v0;
        *v0 = v0.rotate_left(32);
        *v2 = v2.wrapping_add(*v3);
        *v3 = v3.rotate_left(16) ^ *v2;
        *v0 = v0.wrapping_add(*v3);
        *v3 = v3.rotate_left(21) ^ *v0;
        *v2 = v2.wrapping_add(*v1);
        *v1 = v1.rotate_left(17) ^ *v2;
        *v2 = v2.rotate_left(32);
    }

    fn rounds(state: &mut [u64; 4], count: usize) {
        for _ in 0..count {
            Self::round(state);
        }
    }

    fn compress(state: &mut [u64; 4], word: u64) {
        state[3] ^= word;
        Self::rounds(state, C);
        state[0] ^= word;
    }

    fn pack(mut bytes: &[u8]) -> u64 {
        let mut word = 0;
        let mut shift = 0;
        if let Some((chunk, rest)) = bytes.split_first_chunk::<4>() {
            word = u64::from(u32::from_le_bytes(*chunk));
            bytes = rest;
            shift = 32;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<2>() {
            word |= u64::from(u16::from_le_bytes(*chunk)) << shift;
            bytes = rest;
            shift += 16;
        }
        if let Some(&byte) = bytes.first() {
            word |= u64::from(byte) << shift;
        }
        word
    }

    fn blocks(&mut self, bytes: &[u8]) {
        let (chunks, rest) = bytes.as_chunks::<8>();
        for chunk in chunks {
            Self::compress(&mut self.state, u64::from_le_bytes(*chunk));
        }
        self.tail = Self::pack(rest);
    }

    pub(super) fn hash(mut self, bytes: &[u8]) -> u64 {
        self.length = bytes.len();
        self.blocks(bytes);
        self.finish()
    }

    pub(super) fn branch(&self, word: u64) -> u64 {
        let mut branch = *self;
        branch.write_u64(word);
        branch.finish()
    }
}

impl<const C: usize, const D: usize> hash::Hasher for Sip<C, D> {
    fn finish(&self) -> u64 {
        let mut state = self.state;
        let end = (((self.length as u64) & 0xff) << 56) | self.tail;
        Self::compress(&mut state, end);
        state[2] ^= 0xff;
        Self::rounds(&mut state, D);
        state[0] ^ state[1] ^ state[2] ^ state[3]
    }

    fn write(&mut self, mut bytes: &[u8]) {
        let ntail = self.length & 7;
        let needed = 8 - ntail;
        self.length = self.length.wrapping_add(bytes.len());
        if bytes.len() <= 8 {
            let word = match bytes.first_chunk::<8>() {
                Some(word) => u64::from_le_bytes(*word),
                None => Self::pack(bytes),
            };
            let block = self.tail | (word << (8 * ntail));
            self.tail = if bytes.len() < needed {
                block
            } else {
                Self::compress(&mut self.state, block);
                word.unbounded_shr((8 * needed) as u32)
            };
            return;
        }
        if ntail != 0 {
            let (prefix, rest) = bytes.split_at(needed);
            Self::compress(
                &mut self.state,
                self.tail | (Self::pack(prefix) << (8 * ntail)),
            );
            bytes = rest;
        }

        self.blocks(bytes);
    }
}
