use crate::io;
use dope_sys::kernel;

pub(super) mod stay;

/// what a completion means for its row
pub enum Landed {
    Sent(Option<io::Step>, bool),
    Read,
    /// input for a message that waits for something else
    Held,
    End,
    Shut(Result<(), kernel::Error>),
    /// bytes that the peer has not taken, behind our end
    Left(Result<u32, kernel::Error>),
    /// there is no room for what its peer did not take
    Spare,
    Failed(kernel::Error),
    Lost(kernel::Error),
}

impl Landed {
    #[inline(always)]
    pub(super) fn sent(step: io::Step) -> Self {
        let answer = match step {
            io::Step::Room | io::Step::Stuck | io::Step::Spent => None,
            _ => Some(step),
        };
        Self::Sent(answer, false)
    }
}
