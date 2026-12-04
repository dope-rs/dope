use crate::net::error;
use crate::net::error::read::Read;
pub(crate) enum Recv<R, E> {
    Ready(R),
    Closed,
    Failed(Read<E>),
    Pending,
}

pub(crate) enum SendStatus<'d> {
    Complete,
    Failed(error::Write<'d>),
    Pending,
}

pub(crate) enum StageSend<'d> {
    Staged,
    Busy,
    Failed(error::Write<'d>),
}
