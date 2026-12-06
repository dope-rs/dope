use dope_core::dope_sys::io::{reactor::event::Connect, socket::Create};
use std::time;

use dope_core::{
    Errno,
    driver::{result, retained::flight, schedule::clock},
    io::transfer,
};
use o3::base::time::Positive;

use crate::network::conn::oneshot::Cancellation;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Error<C = flight::cancel::Failure> {
    Submit(result::SubmitError),
    Socket(Create),
    Option(Errno),
    Connect(Errno),
    Send(Errno),
    SendAmount {
        observed: transfer::Len,
        submitted: transfer::NonZero,
    },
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
        == std::mem::size_of::<Result<clock::Range, (Cancellation, flight::cancel::Failure)>>()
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
