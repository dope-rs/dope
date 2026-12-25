use crate::io::layer;
use std::fmt;

/// why a guest did not get in
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Why {
    /// its time ran out, or it went for a newcomer; any other reason goes before this one
    Late,
    /// so many connections are all there are, and none of them goes for it
    Full(u32),
    Fault(layer::Fault),
}

impl fmt::Display for Why {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Late => out.write_str("its handshake did not end in time"),
            Self::Full(1) => out.write_str("the only connection is taken"),
            Self::Full(rows) => write!(out, "all {rows} connections are taken"),
            Self::Fault(why) => why.fmt(out),
        }
    }
}
