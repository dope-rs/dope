use crate::io;
use dope::timer;

/// what a turn waits for
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Step {
    /// the message needs more input
    Read,
    /// the message is over
    Rest,
    /// until the bell rings or the due
    Wait,
    /// until earlier output is sent
    Room,
    /// it is larger than an empty buffer, or the output is closed
    Stuck,
    /// the turn has used up its share
    Spent,
    Close,
}

impl Step {
    pub const fn by(self, due: timer::Due) -> io::Pause {
        io::Pause { step: self, due }
    }
}
