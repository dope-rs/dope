//! Driver-owned request lowering and retained submission authority.
use dope_sys::io::request;

use crate::io::fd::handles;

mod connect;
#[cfg(target_os = "linux")]
pub(crate) use connect::submit_options;
pub(crate) use connect::{connect, peer};

pub(crate) enum Context {}

impl request::Context for Context {
    type Target = handles::PhysicalSlot;
    type Outbound = handles::OutboundSlot;
    type Datagram<'d> = handles::Datagram<'d>;

    fn datagram<'d>(fd: &Self::Datagram<'d>) -> Self::Target {
        fd.slot()
    }
}
