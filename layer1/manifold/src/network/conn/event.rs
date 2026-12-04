use dope_core::dope_sys::io::reactor::event::{Entry, Item, Retryable, kind};
use dope_core::{
    driver::{
        receive::{Exhausted, Stale, credit::error::Arm},
        result,
        retained::flight,
        route::{Identity, table::conn},
    },
    io::socket,
};
use o3::{depot::queue::tagged::entry, mem::rc};

use crate::network::conn::pool;
use crate::network::conn::slot::transmit;
use crate::network::conn::{Consumed, Source};

#[derive(Clone, Copy, Debug)]
pub enum ConnectError {
    Create(socket::Create),
    Option(dope_core::Errno),
    Admission(result::SubmitError),
    Connect(dope_core::Errno),
    State(rc::Error),
    Receive(dope_core::Errno),
}

pub enum Socket<'d, ID: Identity, X> {
    Pending,
    Failed {
        key: pool::Key<'d, ID>,
        attempt: X,
        cause: ConnectError,
    },
    Stale,
}

pub enum Connect<'d, ID: Identity, X, A> {
    Connected {
        key: pool::Key<'d, ID>,
        attempt: X,
        peer: A,
    },
    Failed {
        key: pool::Key<'d, ID>,
        attempt: X,
        cause: ConnectError,
    },
    Cancelled {
        key: pool::Key<'d, ID>,
    },
}

#[derive(Debug)]
pub enum ControlRecv {
    Eof,
    Cancelled,
    Failed(dope_core::Errno),
    Credit(Arm),
    NoChunk,
    Discarded {
        /// This receive completed an active raw prefix without emitting a chunk.
        finished: bool,
    },
}

#[derive(Debug)]
pub enum Disposition {
    Control(ControlRecv),
    Parked(ParkRecv),
    Stale(Stale),
    Drop,
}

pub enum Dispatch<E> {
    /// The live receive owner consumed this completion without an application event.
    Settled,
    Ready(E, ControlRecv),
    Deferred,
    Retired,
    Observed(E, ControlRecv),
    Stale(Stale),
    Rejected(E, ParkError),
    Missing,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ParkError {
    Submit(result::SubmitError),
    Credit(Arm),
    Register(entry::Error<conn::Capacity>),
    Full,
    Occupied,
    Unavailable,
}

#[derive(Debug)]
pub enum ParkRecv {
    Deferred,
    Closing,
    Failed(ParkError),
}

/// Move-only receive completion whose exact kernel flight was observed.
/// Deferred delivery can replay its payload without settling kernel authority
/// twice.
#[must_use = "an observed receive completion must be delivered or dropped"]
pub enum Completion<'d, R = ()> {
    Data(Data<'d, R>),
    Eof(Entry<flight::Complete<'d>, kind::Recv, Item<()>>),
    Cancelled(Entry<flight::Complete<'d>, kind::Recv, Item<()>>),
    Exhausted(Entry<flight::Complete<'d>, kind::Recv, Item<Exhausted<'d>>>),
    Starved(Entry<flight::Complete<'d>, kind::Recv, Item<Retryable>>),
    Failed(Entry<flight::Complete<'d>, kind::Recv, Item<dope_core::Errno>>),
}

#[must_use = "observed receive data must be delivered, deferred, or dropped"]
pub struct Data<'d, R = ()> {
    lease: crate::Received<'d>,
    receipt: R,
}

impl<'d, R> Data<'d, R> {
    pub(crate) fn new(lease: crate::Received<'d>, receipt: R) -> Self {
        Self { lease, receipt }
    }

    pub(crate) fn into_parts(self) -> (crate::Received<'d>, R) {
        (self.lease, self.receipt)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendSource {
    Direct,
    Queued,
    Terminal,
    WriteShutdown,
}

/// Exact send operation and typed failure observed by the transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendFailure<E> {
    Direct(E),
    Queued(E),
    Terminal(E),
    WriteShutdown(E),
}

impl From<Option<Source>> for SendSource {
    fn from(source: Option<Source>) -> Self {
        match source {
            Some(Source::Direct) => Self::Direct,
            Some(Source::Queued) => Self::Queued,
            Some(Source::Terminal) => Self::Terminal,
            None => Self::WriteShutdown,
        }
    }
}

impl SendSource {
    pub(in crate::network) fn failure<E>(self, error: E) -> SendFailure<E> {
        match self {
            Self::Direct => SendFailure::Direct(error),
            Self::Queued => SendFailure::Queued(error),
            Self::Terminal => SendFailure::Terminal(error),
            Self::WriteShutdown => SendFailure::WriteShutdown(error),
        }
    }
}

impl<E> SendFailure<E> {
    pub fn into_error(self) -> E {
        match self {
            Self::Direct(error)
            | Self::Queued(error)
            | Self::Terminal(error)
            | Self::WriteShutdown(error) => error,
        }
    }
}

/// The send result at its retained publication owner.
#[must_use = "the send outcome must be dispatched"]
pub enum SendOutcome {
    Direct {
        consumed: Consumed,
    },
    DirectClosed,
    Queued,
    WriteShutdown,
    Terminal,
    Deferred,
    Rejected {
        failure: SendFailure<result::SubmitError>,
    },
    Failed {
        failure: SendFailure<dope_core::Errno>,
    },
    Invalid {
        error: transmit::Invalid,
    },
    Close,
    Pending,
}

const _: () = {
    assert!(std::mem::size_of::<ParkError>() == 3 * std::mem::size_of::<usize>());
    assert!(
        std::mem::size_of::<Data<'static>>() == std::mem::size_of::<crate::Received<'static>>()
    );
    assert!(
        std::mem::align_of::<Data<'static>>() == std::mem::align_of::<crate::Received<'static>>()
    );
    assert!(std::mem::size_of::<SendFailure<dope_core::Errno>>() == std::mem::size_of::<usize>());
    assert!(
        std::mem::size_of::<SendFailure<result::SubmitError>>() <= std::mem::size_of::<usize>()
    );
    assert!(std::mem::size_of::<SendOutcome>() <= 3 * std::mem::size_of::<usize>());
};
