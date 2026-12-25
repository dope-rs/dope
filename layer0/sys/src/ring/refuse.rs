use crate::kernel;
use std::{error, fmt};

/// why a ring was not made
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refuse {
    Memory(kernel::Error),
    /// a filter or a setting forbids io_uring, or the kernel has none
    Barred,
    /// the kernel gives no memory for it, or the user's limit on locked memory is reached
    Locked,
    /// the kernel does not know every operation
    Old,
    /// what the system lacks beside io_uring
    Bare(&'static str),
    Files(kernel::Error),
    Failed(kernel::Error),
}

impl fmt::Display for Refuse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Memory(cause) => write!(f, "no memory for its queues: {cause}"),
            Self::Barred => f.write_str(
                "there is no io_uring for this process: a container's filter forbids it \
                 (--security-opt seccomp=), kernel.io_uring_disabled is set, or the kernel has none",
            ),
            Self::Locked => f.write_str(
                "the kernel gives no memory for a ring; an older one counts it against the limit on \
                 locked memory, which all processes of a user share (ulimit -l, LimitMEMLOCK=, \
                 --ulimit memlock=)",
            ),
            Self::Old => write!(f, "Linux 6.17 or newer is needed, this is {}", release()),
            Self::Bare(what) => f.write_str(what),
            Self::Files(cause) => write!(f, "it takes no table of so many files: {cause}"),
            Self::Failed(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Refuse {}

/// which kernel runs here
fn release() -> String {
    use std::fs::read_to_string;
    let text = read_to_string("/proc/sys/kernel/osrelease");
    text.map_or_else(|_unread| "another".into(), |text| text.trim().into())
}
