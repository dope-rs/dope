/// a byte position in a file, which is never negative
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Offset(libc::off_t);

/// an offset beyond the largest that a file can have
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Overflow {
    pub actual: u64,
    pub maximum: u64,
}

impl Offset {
    pub const fn new(actual: u64) -> Result<Self, Overflow> {
        match actual.cast_signed() {
            position @ 0.. => Ok(Self(position)),
            _ => Err(Overflow {
                actual,
                maximum: i64::MAX as u64,
            }),
        }
    }

    /// the offset right after these leading bytes
    pub const fn after(bytes: &[u8]) -> Self {
        use o3::proof::range::Reach;
        Self(Reach::bytes(bytes).get() as libc::off_t)
    }

    pub(super) const fn raw(self) -> libc::off_t {
        self.0
    }
}

const _: () = {
    assert!(libc::off_t::MAX as u64 == i64::MAX as u64);
    assert!(size_of::<Offset>() == size_of::<u64>() && align_of::<Offset>() == align_of::<u64>());
};
