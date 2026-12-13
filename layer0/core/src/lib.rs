//! Ownership and lifetime contracts.

use o3::{
    base::{cell::region, marker::ThreadBound, num::Epoch},
    depot::queue::{indexed::fifo::forward, links},
};
use std::{convert::Infallible, marker};

pub mod client;
pub mod control;
pub mod driver;
pub mod executor;
pub mod io;
pub mod platform;
pub mod ring;
pub mod topology;

pub use dope_sys::{self, Errno};
use dope_sys::{
    engine::{self, Port},
    io::reactor::complete,
    memory::Receive,
    ring::cqe::{flags::Flags, outcome::Outcome},
    table::{permit, token},
};
use driver::{life::native::Context, retained::flight::Echo};
use io::socket::option::MAX_STREAM_OPTIONS;
pub use o3;
use ring::{Engine, Spec, tuning};

type LocalMarker<T> = marker::PhantomData<(fn(T) -> T, ThreadBound)>;
type Regions<'d> = (
    region::Token<region::Identity<'d>>,
    region::Token<region::Identity<'d, 1>>,
);
type Token = token::Encoded<Context>;
type Observed = complete::Parts<Token, Outcome, Flags>;
type Pool = <Backend as engine::raw::Native>::Pool<Receive>;
type Ring = <Backend as engine::raw::Native>::Ring<Token, Receive>;
type Occupied<'a> = tuning::Occupied<'a, Echo, MAX_STREAM_OPTIONS>;
type Reject = <Ring as Port<Token>>::Reject;
type Keep = forward::Row<tuning::Record<Echo>, tuning::Values<MAX_STREAM_OPTIONS>>;
type Stopped = <Backend as engine::raw::Native>::Stopped<Token, Receive, Keep>;
type Vacancy<'a> = <<Ring as Port<Token>>::Queue<'a> as engine::Queue<'a, Token>>::Vacancy;
type Update = <Backend as engine::raw::Native>::Update;
type Primary = <Backend as engine::raw::Native>::Refuse<Token, Receive>;
type Resources = <Backend as engine::raw::Native>::Kept<Token, Receive>;
type Released = <Backend as engine::raw::Native>::Freed<Token, Receive>;
type ReleasePrimary = (
    <Backend as engine::raw::Native>::Removed,
    <Backend as engine::raw::Native>::Slot,
);
type Unmap = <Engine as Spec>::Unmap;
type Permits = <Backend as permit::Source>::Queue<Epoch, links::Index>;
type CancelRejection = <Engine as Spec>::Reject;
type Fault = <Engine as Spec>::Fault;
type Reported = <Engine as Spec>::Reported;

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
    }
    target_os = "macos" => {
        pub use dope_kqueue::Backend;
    }
}
