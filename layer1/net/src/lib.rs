//! Ownership and lifetime contracts.
//!
//! Reservation cannot widen the lifetime of the protocol owner it borrows.
//! Read access alone does not prove immutable payload geometry.

use dope_core::io::fd::outbound;
use o3::{
    alloc,
    buffer::pool::{GrowingError, LayoutError},
    depot::{self, heap, queue::pool},
};

pub mod link;
pub mod tcp;
pub mod unix;

use std::borrow::Borrow;

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::table::{self, bounds},
    },
    io::{
        fd::handles,
        socket::{
            self,
            install::{Error, Install},
            option,
        },
    },
};

use crate::link::egress::create;

/// Failure to construct retained network resources before a route is bound.

#[derive(Debug)]
pub enum Resource {
    Config(ConfigError),
    Descriptor(outbound::Error),
    Binding(BindingError),
    BufferLayout(BufferLayout),
    Pool(GrowingError),
    Allocation(alloc::Error),
    Queue(alloc::Error),
    Heap(heap::Error),
    Exhausted(alloc::Exhausted),
    Credit(alloc::Error),
    Egress(create::Error),
}

/// Construction input which violates a relationship not already encoded by
/// its component types.

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ConfigError {
    ReceiveLayout(pool::Error),
    ReceiveWidth(depot::Bounds),
    PhysicalBelowLogical {
        logical: table::Capacity,
        physical: table::Capacity,
    },
    RouteSegment(bounds::SegmentError),
    FlightCapacity(flight::ScaleError),
}

/// Failure while binding a network resource to driver ownership.

#[derive(PartialEq, Eq, Debug)]
pub enum BindingError {
    AlreadyBound,
    Bootstrap(Error),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum BufferKind {
    Receive,
    Send,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct BufferLayout {
    kind: BufferKind,
    cause: LayoutError,
}

impl BufferLayout {
    pub const fn new(kind: BufferKind, cause: LayoutError) -> Self {
        Self { kind, cause }
    }

    pub const fn kind(self) -> BufferKind {
        self.kind
    }

    pub const fn cause(self) -> LayoutError {
        self.cause
    }
}

pub trait Transport: Sized {
    type Addr;
    /// Retained kernel storage converted from an already validated address.
    type Prepared: socket::Prepared + for<'a> From<&'a Self::Addr>;
    type StreamConfig: Default + Copy;

    /// Resolves stream tuning into an owned, allocation-free kernel plan.
    fn options(config: Self::StreamConfig) -> option::Set;
}

pub trait Listen: Transport {
    type ListenerConfig: Default + Clone;
    type BoundListener;

    fn bind<'d>(
        driver: &mut driver::Local<'d>,
        addr: &Self::Addr,
        cap: socket::Backlog,
        config: &Self::ListenerConfig,
        options: &mut option::Set,
    ) -> Result<(handles::Descriptor<'d>, Local<Self>), BindingError>;

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: Self::BoundListener,
    ) -> Result<(handles::Descriptor<'d>, Local<Self>), BindingError>;
}

type Local<T> = <<T as Transport>::Prepared as socket::Prepared>::Local;

trait Builtin: Transport {
    type Policy;
    type Native<'a>: From<&'a Self::Addr> + Borrow<Self::Prepared>
    where
        Self::Addr: 'a;
}

impl<T, P> Listen for T
where
    T: Builtin<Policy = P>,
    T::Prepared: socket::Bind<P>,
    P: Default + Clone,
{
    type ListenerConfig = P;
    type BoundListener = socket::Listener<T::Prepared>;

    fn bind<'d>(
        driver: &mut driver::Local<'d>,
        addr: &Self::Addr,
        cap: socket::Backlog,
        config: &P,
        options: &mut option::Set,
    ) -> Result<(handles::Descriptor<'d>, Local<Self>), BindingError> {
        let native = T::Native::from(addr);
        Install::bind_stream::<T::Prepared, P>(driver, native.borrow(), cap, config, options)
            .map_err(BindingError::Bootstrap)
    }

    fn adopt<'d>(
        driver: &mut driver::Local<'d>,
        bound: Self::BoundListener,
    ) -> Result<(handles::Descriptor<'d>, Local<Self>), BindingError> {
        Install::adopt_bound(driver, bound).map_err(BindingError::Bootstrap)
    }
}
