//! Ownership and lifetime contracts.

use o3::base::{cell::region, marker::ThreadBound, num::Epoch};
use std::{convert::Infallible, marker};

pub mod client;
pub mod control;
pub mod driver;
pub mod executor;
pub mod io;
pub mod platform;
pub mod signal;
pub mod topology;

pub use dope_sys::{self, Errno};
use dope_sys::{
    engine::{Removal, Source, Storage, admit, shutdown},
    kernel,
    table::permit,
};
use driver::{
    life::native::{Context, Receive, host::Host},
    receive,
    result::poll,
};
pub use o3;

type LocalMarker<T> = marker::PhantomData<(fn(T) -> T, ThreadBound)>;
type Regions<'d> = (
    region::Token<region::Identity<'d>>,
    region::Token<region::Identity<'d, 1>>,
);
type Engine = <Backend as Source<Host>>::Backend;
type Primary = <Backend as Storage<Context, Receive>>::Primary;
type Removed = <Backend as Storage<Context, Receive>>::Removed;
type Resources = <Backend as Storage<Context, Receive>>::Cleanup;
type Released = <Backend as Storage<Context, Receive>>::Release;
type RemoveSlot = <Backend as Removal>::Slot;
type ReleasePrimary = (Removed, RemoveSlot);
type Unmap = shutdown::Failure<<Backend as kernel::Source>::Unmap>;
type Permits = <Backend as permit::Source>::Queue<Epoch, receive::Index>;
use dope_sys::table::token::host;
use driver::retained::flight::{Arena, Echo};

type CancelRejection = <Backend as admit::Native>::Error<(Echo, admit::Cause<poll::Cause>)>;
type Fault = <Arena as host::raw::Drain>::Fault;
type Reported = <Arena as host::raw::Drain>::Reported;

/// Failure from the first or second branch of a statically composed operation.
#[derive(Debug)]
pub enum BranchError<A, B> {
    /// The first branch failed.
    First(A),
    /// The second branch failed.
    Second(B),
}

impl<A, B> From<Infallible> for BranchError<A, B> {
    fn from(value: Infallible) -> Self {
        match value {}
    }
}

cfg_select! {
    target_os = "linux" => {
        pub use dope_uring::Backend;
        pub mod ring;
    }
    target_os = "macos" => {
        pub use dope_kqueue::Backend;
    }
}
