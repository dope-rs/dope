use crate::stream;
use dope::manifold::network::datagram::packet::{Packet, Retainer};
use o3::base::Either;

pub trait Input<'d>: stream::Recv {
    const RETAINS: bool;
    type Commit;

    fn source<'a>(
        input: &'a mut Packet<'_, 'd>,
        keep: Retainer<'d>,
    ) -> Either<&'a mut [u8], Self::Commit>;
}

impl Input<'_> for Vec<u8> {
    const RETAINS: bool = false;
    type Commit = ();

    fn source<'a>(input: &'a mut Packet<'_, '_>, _: Retainer<'_>) -> Either<&'a mut [u8], ()> {
        Either::Left(input.as_mut())
    }
}

impl<'d, const ADAPTIVE: bool> Input<'d> for stream::RecvBuffer<'d, ADAPTIVE> {
    const RETAINS: bool = true;
    type Commit = Retainer<'d>;

    fn source<'a>(
        _: &'a mut Packet<'_, 'd>,
        keep: Retainer<'d>,
    ) -> Either<&'a mut [u8], Retainer<'d>> {
        Either::Right(keep)
    }
}
