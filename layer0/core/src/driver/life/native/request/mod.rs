//! Driver-owned request lowering and retained submission authority.
use dope_sys::io::request;

use crate::io::fd::handles;

mod connect;
pub(crate) use connect::Connect;
pub(crate) mod permits;

pub(crate) enum Context {}

impl request::Context for Context {
    type Target = handles::PhysicalSlot;
    type Outbound = handles::OutboundSlot;
    type Datagram<'d> = handles::Datagram<'d>;

    fn datagram<'d>(fd: &Self::Datagram<'d>) -> Self::Target {
        fd.slot()
    }
}
