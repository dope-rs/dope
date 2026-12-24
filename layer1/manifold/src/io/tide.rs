use crate::io;

/// what is in front of the free bytes
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Tide {
    /// nothing: what does not fit now never will
    Clear,
    /// bytes of this turn or an earlier one
    Busy,
    /// an end: nothing goes out any more
    Shut,
}

impl Tide {
    /// the step behind a place that was too small, asked where it was
    #[cold]
    pub const fn full(self) -> io::Step {
        match self {
            Self::Busy => io::Step::Room,
            Self::Clear | Self::Shut => io::Step::Stuck,
        }
    }
}
