use o3::data::bytes::write;

/// a variable-length integer of up to 62 bits (RFC 9000, 16)
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Varint(u64);

impl Varint {
    pub const ZERO: Self = Self(0);
    pub const MAX: Self = Self((1 << 62) - 1);

    pub const fn new(value: u64) -> Option<Self> {
        if value > Self::MAX.0 {
            None
        } else {
            Some(Self(value))
        }
    }

    pub const fn most(value: u64) -> Self {
        if value > Self::MAX.0 {
            Self::MAX
        } else {
            Self(value)
        }
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    /// encodes in exactly `N` bytes, `None` if it needs more
    ///
    /// ```
    /// use dope_quic::codec::Varint;
    ///
    /// assert_eq!(Varint::from(37u8).wide(), Some([0x40, 37]));
    /// assert_eq!(Varint::from(64u8).wide::<1>(), None);
    /// ```
    pub const fn wide<const N: usize>(self) -> Option<[u8; N]> {
        const { assert!(matches!(N, 1 | 2 | 4 | 8)) }
        let bits = 8 * N as u32 - 2;
        if self.0 >> bits != 0 {
            return None;
        }
        let word = self.0 | (N.trailing_zeros() as u64) << bits;
        match (word << (62 - bits)).to_be_bytes().first_chunk() {
            Some(bytes) => Some(*bytes),
            None => None,
        }
    }

    pub(super) const fn read(word: [u8; 8], size: usize) -> Self {
        Self((u64::from_be_bytes(word) << 2) >> (66 - 8 * size as u32))
    }

    /// its bytes from the first on, and how many count
    pub const fn word(self) -> ([u8; 8], usize) {
        let (word, size) = match self.0 {
            ..0x40 => (self.0 << 56, 1),
            0x40..0x4000 => ((1 << 14 | self.0) << 48, 2),
            0x4000..0x4000_0000 => ((2 << 30 | self.0) << 32, 4),
            _ => (3 << 62 | self.0, 8),
        };
        (word.to_be_bytes(), size)
    }

    /// the same for a pen, in as few bytes as it takes
    #[inline(always)]
    pub fn text(self) -> impl write::Phrase {
        let (one, two, four, eight) = match self.0 {
            ..0x40 => (Some([self.0 as u8]), None, None, None),
            0x40..0x4000 => {
                let word = 1 << 14 | self.0 as u16;
                (None, Some(word.to_be_bytes()), None, None)
            }
            0x4000..0x4000_0000 => {
                let word = 2 << 30 | self.0 as u32;
                (None, None, Some(word.to_be_bytes()), None)
            }
            _ => {
                let word = 3 << 62 | self.0;
                (None, None, None, Some(word.to_be_bytes()))
            }
        };
        ((one, two), (four, eight))
    }

    /// largest length that fits in `room` together with its length prefix
    pub(crate) const fn fit(room: usize) -> usize {
        let wide = Self::most(room as u64).size();
        let slim = wide.div_ceil(2);
        let few = (1 << (8 * slim - 2)) - 1;
        let (many, less) = (room.saturating_sub(wide), room.saturating_sub(slim));
        if less <= few {
            less
        } else if many < few {
            few
        } else {
            Self::most(many as u64).get() as usize
        }
    }

    pub const fn size(self) -> usize {
        self.word().1
    }
}

impl From<u8> for Varint {
    fn from(value: u8) -> Self {
        Self(value.into())
    }
}

impl From<u16> for Varint {
    fn from(value: u16) -> Self {
        Self(value.into())
    }
}

impl From<u32> for Varint {
    fn from(value: u32) -> Self {
        Self(value.into())
    }
}
