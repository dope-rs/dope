use dope_core::{Errno, platform::thread};
use dope_runtime::process::{failure::bus, lifecycle};


use crate::harness::scenario::process::deadline;

/// Exact failure boundary of a managed test scenario.
#[derive(Debug)]
pub enum Error<E> {
    Deadline(deadline::Error),
    Start(thread::Error),
    ShutdownCreate(bus::Create),
    ShutdownFire(Errno),
    Readiness(lifecycle::WaitError),
    Server {
        output: Result<(), E>,
        report: bus::Report,
    },
}
