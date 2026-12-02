use crate::driver::result::{poll, poll::fault::Fault};
use dope_sys::{Errno, kernel};

/// Exact failure retained beside the attempt which still owns native retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    Completion(Fault),
    Reactor {
        cause: poll::Cause,
        completion: Option<Fault>,
    },
    File(poll::Cause),
    Tuning,
    TimerRefresh(Errno),
}

impl Cause {
    #[cfg(target_os = "linux")]
    pub(super) fn file(error: <crate::Engine as dope_sys::engine::raw::Poll>::Error) -> Self {
        Self::File(poll::Cause::from(error))
    }
}

pub(in crate::driver) fn terminate(cause: Cause) -> ! {
    kernel::Fatal::Retirement(&cause).terminate()
}
