use crate::io;
use dope_sys::kernel;

/// what a completion means for its row
pub enum Landed {
    Sent(Option<io::Step>, bool),
    Read,
    /// input for a message that waits for something else
    Held,
    End,
    Shut(Result<(), kernel::Error>),
    Failed(kernel::Error),
    Lost(kernel::Error),
}

impl Landed {
    #[inline(always)]
    pub(super) fn sent(step: io::Step) -> Self {
        let answer = match step {
            io::Step::Again(_) => None,
            _ => Some(step),
        };
        Self::Sent(answer, false)
    }
}
