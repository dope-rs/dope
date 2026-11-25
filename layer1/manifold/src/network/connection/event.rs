use dope_core::{
    driver::{
        receive::{Stale, credit::error::Arm},
        result, route,
        route::{Identity, kind, table::conn},
    },
    io::{event::net::recv, recv::Lease, socket, transfer},
};
use o3::{depot::queue::tagged::entry, mem::rc};

use crate::network::connection;
use crate::network::connection::pool;
use crate::network::connection::pool::recv::arrival::QueuedControl;
use crate::network::connection::slot::transmit;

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
pub type Completion<'d, R = ()> = Kind<Data<'d, R>, QueuedControl<'d>>;

#[must_use = "an observed receive completion must be delivered or dropped"]
pub enum Kind<D, C> {
    Data(D),
    Control(C),
}

#[must_use = "observed receive data must be delivered, deferred, or dropped"]
pub struct Data<'d, R = (), K: route::Selection = route::Route> {
    token: route::Erased<'d, kind::Recv, K>,
    lease: Lease<'d>,
    receipt: R,
}

impl<'d, K: route::Selection> Data<'d, (), K> {
    pub(in crate::network::connection) fn new(token: route::Erased<'d, kind::Recv, K>, lease: Lease<'d>) -> Self {
        Self {
            token,
            lease,
            receipt: (),
        }
    }

    pub(in crate::network::connection) fn erase_route(self) -> Data<'d> {
        Data::new(self.token.erase_route(), self.lease)
    }

    pub(in crate::network::connection) fn with_receipt<R>(self, receipt: R) -> Data<'d, R, K> {
        Data {
            token: self.token,
            lease: self.lease,
            receipt,
        }
    }
}

impl<'d, R, K: route::Selection> Data<'d, R, K> {
    pub(in crate::network::connection) const fn token(&self) -> route::Erased<'d, kind::Recv, K> {
        self.token
    }

    pub(in crate::network::connection) fn into_parts(self) -> (Data<'d, (), K>, R) {
        (Data::new(self.token, self.lease), self.receipt)
    }

    pub(in crate::network::connection) fn into_lease(self) -> (Lease<'d>, R) {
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

impl SendSource {
    pub(in crate::network::connection) fn failure<E>(self, error: E) -> SendFailure<E> {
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
    Direct { consumed: connection::Consumed },
    DirectClosed,
    Queued { acknowledged: transfer::Len },
    WriteShutdown,
    Terminal,
    Rejected { failure: SendFailure<result::SubmitError> },
    Failed { failure: SendFailure<dope_core::Errno> },
    Invalid { error: transmit::Invalid },
    Close,
    Pending,
}

const _: () = {
    assert!(std::mem::size_of::<ParkError>() == 3 * std::mem::size_of::<usize>());
    assert!(
        std::mem::size_of::<Completion<'static>>()
            <= std::mem::size_of::<recv::Completion<'static>>()
    );
    assert!(
        std::mem::size_of::<Data<'static>>()
            == std::mem::size_of::<(route::Erased<'static, kind::Recv>, Lease<'static>)>()
    );
    assert!(
        std::mem::align_of::<Data<'static>>()
            == std::mem::align_of::<(route::Erased<'static, kind::Recv>, Lease<'static>)>()
    );
    assert!(
        std::mem::size_of::<QueuedControl<'static>>()
            == std::mem::size_of::<recv::Control<'static>>()
    );
    assert!(
        std::mem::align_of::<QueuedControl<'static>>()
            == std::mem::align_of::<recv::Control<'static>>()
    );
    assert!(std::mem::size_of::<SendFailure<dope_core::Errno>>() == std::mem::size_of::<usize>());
    assert!(
        std::mem::size_of::<SendFailure<result::SubmitError>>() <= std::mem::size_of::<usize>()
    );
    assert!(
        std::mem::size_of::<SendOutcome>() <= 3 * std::mem::size_of::<usize>()
    );
};
