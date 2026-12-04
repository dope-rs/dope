use dope_core::dope_sys::io::socket::record;
use dope_core::{Errno, platform::thread};
use dope_runtime::process::{control, failure::bus};

use crate::harness::scenario::process::deadline;

/// Exact failure boundary of a managed test scenario.
#[derive(Debug)]
pub enum Error<E> {
    Deadline(deadline::Error),
    Start(thread::Error),
    ShutdownCreate(record::Error),
    ShutdownFire(Errno),
    Readiness(control::WaitError),
    Server {
        output: Result<(), E>,
        report: bus::Report,
    },
}
