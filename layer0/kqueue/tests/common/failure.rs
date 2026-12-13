use dope_kqueue::table::change;
use dope_sys::{
    Errno,
    io::reactor::ready,
    table::change::{Filter, Index},
};

use crate::common::slots::{Slots, inputs::Missing};

type Position = <Slots as change::Slots>::Index;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Ready(ready::Cause),
    Revoke {
        fd: usize,
        filter: Filter,
        errno: Errno,
    },
    Backing(Index<Position>),
    Missing(Missing),
    System(Errno),
}

impl From<ready::Cause> for Failure {
    fn from(cause: ready::Cause) -> Self {
        Self::Ready(cause)
    }
}

impl ready::Failure for Failure {
    type Index = Position;
    type Missing = Missing;
    type Operation = ();

    fn revoke(fd: usize, filter: Filter, errno: Errno) -> Self {
        Self::Revoke { fd, filter, errno }
    }

    fn missing((): (), cause: Missing) -> Self {
        Self::Missing(cause)
    }

    fn system((): (), errno: Errno) -> Self {
        Self::System(errno)
    }
}

impl From<Index<Position>> for Failure {
    fn from(error: Index<Position>) -> Self {
        Self::Backing(error)
    }
}
