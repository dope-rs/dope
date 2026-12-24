use std::{error, fmt, num};

/// a connection limit below the number of workers
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Few {
    pub most: num::NonZeroU32,
    pub workers: num::NonZeroUsize,
}

impl fmt::Display for Few {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { most, workers } = self;
        write!(
            f,
            "at most {most} connections are too few for {workers} workers, each opens one of its own"
        )
    }
}

impl error::Error for Few {}
