use std::{error, fmt};

/// a CPU that the asking thread may not use
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Absent(pub(super) u16);

impl fmt::Display for Absent {
    #[inline]
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let number = self.0;
        write!(
            out,
            "CPU {number} is not one of those that this program may use"
        )
    }
}

impl error::Error for Absent {}
