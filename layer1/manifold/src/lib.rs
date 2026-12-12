//! Typed operations retain storage, exclusive borrows, and callback identity.

pub mod app;
pub mod client;
pub mod file;
pub mod network;
pub mod service;
pub mod timing;

use std::{marker::PhantomData, mem, num};

use app::{creation, env};
use client::conn::engine::Machine;
/// The route identity vocabulary every manifold generic is parameterized by.
pub use dope_core::driver::route;
use dope_core::{
    dope_sys::{engine::admit, table::token::host},
    driver::{result::poll, retained::flight, route::table, schedule::clock},
};
use dope_net::link::egress::ResidentSize;
use o3::{
    base::{cell::region, time::Positive},
    buffer::{
        bytes::bounded,
        hold::limits,
        storage::{self, provided},
    },
};

type Received<'d, A = provided::raw::Open> =
    bounded::Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, A, ()>>>;
type Shared<'d, A> = bounded::Value<storage::Shared<provided::raw::Owner<'d, A, ()>>>;
type Lane<'d, ID> = region::Identity<'d, 0, (<ID as route::Identity>::Path, ())>;

type Family<T> = PhantomData<fn() -> T>;
type Pooled<'w, 'd, ID, N, E, R, I, const ENDPOINTS: usize, F, X, H> = Machine<
    'w,
    'd,
    ID,
    N,
    service::Pool<'d, ID, <E as env::Spec>::Transport, R, I, ENDPOINTS, F>,
    E,
    X,
    H,
>;

type Flights<'d, ID> = flight::raw::Slots<'d, ID>;
type CancelRejection =
    <dope_core::Backend as admit::Native>::Error<(flight::Echo, admit::Cause<poll::Cause>)>;

/// Preserves a caller's typed factory failure without erasing the framework's
/// own construction failure.

#[derive(Debug)]
pub enum BuildError<E> {
    Create(creation::Error),
    Factory(E),
}

impl<E> From<creation::Error> for BuildError<E> {
    fn from(error: creation::Error) -> Self {
        Self::Create(error)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ConfigError {
    ConnectorOutboundCapacity {
        requested: usize,
        available: usize,
    },
    DatagramPendingZero,
    DatagramPendingCapacity(table::Invalid),
    DatagramReceiveCapacity {
        slots: num::NonZero<usize>,
        bytes: num::NonZero<usize>,
    },
    DatagramFlightZero,
    DatagramFlightCapacity(table::Invalid),
    ListenerCapacity(table::Invalid),
    ListenerAcceptCapacity {
        actual: usize,
        maximum: usize,
    },
    ListenerBoundedEgress {
        body: ResidentSize,
    },
    ListenerUnboundedEgress,
    ListenerWriteFlights {
        actual: usize,
        maximum: usize,
    },
    RetainedReceiveCapacity {
        connections: usize,
        each: usize,
        minimum: usize,
    },
    ScopedReceiveCapacity(limits::Error),
    WatchdogOrder {
        period: Positive,
        deadline: Positive,
    },
    WatchdogRange(clock::Range<Positive>),
}

const _: () = {
    assert!(mem::size_of::<ConfigError>() == 5 * mem::size_of::<usize>());
    assert!(mem::align_of::<ConfigError>() == mem::align_of::<clock::Range>());
    assert!(!mem::needs_drop::<ConfigError>());
};

type Reported = <flight::Arena as host::raw::Drain>::Reported;
