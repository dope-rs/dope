use std::time;

use dope_core::{Errno, platform::thread};
use dope_runtime::process::{failure::bus, lifecycle::WaitError};


#[derive(Debug)]
pub enum Error {
    Overflow {
        duration: time::Duration,
    },
    Create(bus::Create),
    Start(thread::Error),
    Cancel(Errno),
    Worker {
        cancel: Option<Errno>,
        output: Result<(), WaitError>,
        report: bus::Report,
    },
}
