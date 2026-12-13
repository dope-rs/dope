use std::time;

use dope_core::{
    Errno,
    dope_sys::{io::socket::record, thread},
};
use dope_runtime::process::{control::WaitError, failure::bus};

#[derive(Debug)]
pub enum Error {
    Overflow {
        duration: time::Duration,
    },
    Create(record::Error),
    Start(thread::Error),
    Cancel(Errno),
    Worker {
        cancel: Option<Errno>,
        output: Result<(), WaitError>,
        report: bus::Report,
    },
}
