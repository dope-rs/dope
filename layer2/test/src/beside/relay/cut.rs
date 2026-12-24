use std::time;

/// where a connection is cut, or held for a time
#[derive(Clone, Copy, Debug)]
pub enum Cut {
    Never,
    Up(usize),
    Down(usize),
    Hold(usize, time::Duration),
}

impl Cut {
    pub const fn limit(self, long: time::Duration) -> time::Duration {
        match self {
            Self::Hold(_, limit) => limit,
            _ => long,
        }
    }
}
