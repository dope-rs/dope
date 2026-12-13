use std::time;

use crate::harness::sealed;

pub mod process;
pub mod run;

pub const TIMEOUT: time::Duration = time::Duration::from_secs(2);

pub enum Signal {
    Terminate,
    Interrupt,
}

impl Signal {
    pub fn try_send(self) -> Result<(), dope_core::Errno> {
        sealed::try_send(match self {
            Self::Terminate => libc::SIGTERM,
            Self::Interrupt => libc::SIGINT,
        })
    }
}
