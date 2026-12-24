use std::time;

/// whole milliseconds, or forever
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Span(pub(super) u64);

impl Span {
    pub const ZERO: Self = Self(0);
    pub const NEVER: Self = Self(u64::MAX);

    pub const fn ms(count: u64) -> Self {
        Self(count)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl From<time::Duration> for Span {
    fn from(span: time::Duration) -> Self {
        use o3::proof::{outcome::Dry, range::Tenure};
        match Tenure::try_new(span).map(Tenure::ceil) {
            Err(Dry) => Self::ZERO,
            Ok(Ok(ms)) => Self(ms.get()),
            Ok(Err(_)) => Self::NEVER,
        }
    }
}
