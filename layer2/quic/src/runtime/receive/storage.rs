use crate::runtime::receive::Input;
use crate::stream;

/// Selects copied or retained packet admission without runtime dispatch.
pub trait Storage<'d>: Input<'d> {
    const RETAINS: bool;
}

impl<'d> Storage<'d> for Vec<u8> {
    const RETAINS: bool = false;
}

impl<'d, const ADAPTIVE: bool> Storage<'d> for stream::RecvBuffer<'d, ADAPTIVE> {
    const RETAINS: bool = true;
}
