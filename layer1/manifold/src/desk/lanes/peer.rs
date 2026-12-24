use crate::desk::{self, lanes};
use dope::timer;

/// the peer of a lane, and the state of the connection
pub(crate) struct Peer<'d, U: desk::Pool> {
    pub(crate) life: Life,
    pub(crate) group: desk::Group<'d, U>,
    /// index of the peer in its crowd
    pub(crate) target: u32,
    /// its number, if the group has a fixed or limited count
    pub(crate) number: Option<lanes::Number>,
    pub(crate) begun: Option<timer::Tick>,
    pub(crate) arrived: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Life {
    Free,
    Dial,
    Up,
    /// its peer was removed, it stays for the asker that keeps it
    Last,
    /// its peer was removed, it ends with its last order
    Gone,
}

impl Life {
    /// whether its crowd counts it
    pub(crate) const fn is_counted(self) -> bool {
        matches!(self, Self::Dial | Self::Up)
    }
}

/// why a lane ended
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Loss {
    /// closed by us, or as agreed
    Given,
    Over,
    Lost,
    Denied,
}
