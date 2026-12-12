use crate::stream;

pub trait Input<'d>: stream::Recv {
    const RETAINS: bool;
}

impl Input<'_> for Vec<u8> {
    const RETAINS: bool = false;
}

impl<'d, const ADAPTIVE: bool> Input<'d> for stream::RecvBuffer<'d, ADAPTIVE> {
    const RETAINS: bool = true;
}
