use dope_core::dope_sys::io::{reactor::event::Connect, socket::Create};
use std::time;

use dope_core::{
    Errno,
    driver::{result, route::indices::SlotIndex, schedule::clock},
    io::transfer,
};
use o3::{
    base::time::Positive,
    depot::{self, heap::keyed},
};

use crate::network::conn::oneshot::{Cancellation, Index};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Error<C = crate::CancelReject> {
    Submit(result::SubmitError),
    Socket(Create),
    Option(Errno),
    Connect(Errno),
    Send(Errno),
    SendAmount {
        observed: transfer::Len,
        submitted: transfer::NonZero,
    },
    SendOffset(depot::Bounds),
    Position(SlotIndex),
    Deadline(keyed::Error<Index>),
    SendDeadlineOverflow(clock::Range<Positive>),
    ConnectTimeout {
        late_by: time::Duration,
    },
    SendTimeout {
        late_by: time::Duration,
    },
    Cancelled,
    Cancellation((Cancellation, C)),
    Abandoned,
}

const _: () = assert!(
    std::mem::size_of::<Error>()
        == std::mem::size_of::<Result<clock::Range, (Cancellation, crate::CancelReject)>>()
);

impl<C: Copy> From<(Cancellation, &C)> for Error<C> {
    fn from((reason, failure): (Cancellation, &C)) -> Self {
        Self::Cancellation((reason, *failure))
    }
}

impl From<Cancellation> for Error {
    fn from(reason: Cancellation) -> Self {
        match reason {
            Cancellation::Cancelled => Self::Cancelled,
            Cancellation::ConnectTimeout { late_by } => Self::ConnectTimeout { late_by },
            Cancellation::SendTimeout { late_by } => Self::SendTimeout { late_by },
        }
    }
}

impl From<Connect> for Error {
    fn from(error: Connect) -> Self {
        match error {
            Connect::Option(errno) => Self::Option(errno),
            Connect::Connect(errno) => Self::Connect(errno),
        }
    }
}
