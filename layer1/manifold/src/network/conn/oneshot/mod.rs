use dope_core::driver::{result, route::table::bounds};
use o3::{
    alloc,
    depot::{arena::slab::external::errors, capacity, heap},
    mem::slot,
};
use std::time;

pub use error::Error;
pub use request::Request;

mod error;
mod request;

/// The caller's original reason for stopping one send.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cancellation {
    Cancelled,
    ConnectTimeout { late_by: time::Duration },
    SendTimeout { late_by: time::Duration },
}

pub enum Progress<A> {
    Idle,
    Pending,
    Complete {
        authority: A,
        result: Result<(), Error>,
    },
}

pub enum Rejection {
    Busy(Busy),
    Rejected(result::SubmitError),
    Outside(bounds::Excluded),
    Exhausted(errors::Exhausted),
}

pub enum Busy {
    Slot,
    Descriptor,
    Submit(result::SubmitError),
}

pub mod raw;
mod routes;

type Deadlines<'d> = alloc::raw::Block<
    heap::raw::Capacity<(routes::Index, routes::Due<'d>), u32, (), capacity::Count, true>,
    u32,
>;
type Submission<'a, R> = Result<(), (slot::Occupied<'a, R>, Rejection)>;
