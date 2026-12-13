use dope_core::dope_sys::io::{
    reactor::{complete::flags::Flow, event::kind},
    socket::Create,
};
use dope_core::{
    driver::{
        receive::{Exhausted, Stale, credit::error::Arm},
        result, route,
    },
    io::{event::Retryable, transfer},
};
use o3::{base::num::bounded, depot::queue::tagged::entry, mem::rc};

use crate::network::conn::Source;
use crate::network::conn::slot::transmit;

#[derive(Clone, Copy, Debug)]
pub enum ConnectError {
    Create(Create),
    Option(dope_core::Errno),
    Admission(result::SubmitError),
    Connect(dope_core::Errno),
    State(rc::Error),
    Receive(dope_core::Errno),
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

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ParkError {
    Submit(result::SubmitError),
    Credit(Arm),
    Register(entry::Error<bounded::raw::U32<1, { route::SLOT_MASK as u32 }>>),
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
    Control(Buffered<'d>),
}

pub struct Buffered<'d>(
    pub(crate) route::Erased<'d, kind::Recv>,
    pub(crate) Flow,
    pub(crate) Deferred<'d>,
);

pub(crate) enum Deferred<'d> {
    Eof,
    Cancelled,
    Exhausted(Exhausted<'d>),
    Starved(Retryable),
    Failed(dope_core::Errno),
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
pub(crate) enum SendOutcome<C> {
    Direct {
        completed: C,
    },
    DirectClosed,
    Queued(transfer::NonZero),
    Settled,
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
    assert!(
        size_of::<ParkError>()
            == if cfg!(target_os = "macos") {
                32
            } else {
                3 * size_of::<usize>()
            }
    );
    assert!(
        std::mem::size_of::<Data<'static>>() == std::mem::size_of::<crate::Received<'static>>()
    );
    assert!(
        std::mem::align_of::<Data<'static>>() == std::mem::align_of::<crate::Received<'static>>()
    );
    assert!(std::mem::size_of::<SendFailure<dope_core::Errno>>() == std::mem::size_of::<usize>());
    assert!(
        size_of::<SendFailure<result::SubmitError>>()
            == if cfg!(target_os = "macos") { 32 } else { 2 }
    );
    assert!(
        size_of::<SendOutcome<transfer::Len>>() == if cfg!(target_os = "macos") { 32 } else { 12 }
    );
};
