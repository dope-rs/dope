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

    pub(crate) const fn word(self) -> ([u8; 8], usize) {
        let class = self.class();
        let bits = 8 << class;
        let word = self.0 | (class as u64) << (bits - 2);
        ((word << (64 - bits)).to_be_bytes(), 1 << class)
    }

    const fn class(self) -> u32 {
        (self.0 > 0x3f) as u32 + (self.0 > 0x3fff) as u32 + (self.0 > 0x3fff_ffff) as u32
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
        1 << self.class()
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
