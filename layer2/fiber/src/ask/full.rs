use std::{error, fmt};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Full(pub usize);

impl fmt::Display for Full {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            0 => f.write_str("the handle has no place in this turn"),
            most => write!(
                f,
                "more than {most} open questions of one fiber at one pool: `join` states how many"
            ),
        }
    }
}

impl error::Error for Full {}
