use dope_core::driver::{
    result,
    route::{self, table::bounds},
};
use o3::{
    depot::{
        arena::slab::external::{self, errors},
        heap::keyed,
    },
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
    Rejected(Error),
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

type Index = external::Address<{ route::SLOT_MASK as u32 + 1 }>;
type Deadlines<'d> = keyed::raw::Table<Index, routes::Due<'d>>;
type Submission<'a, R> = Result<(), (slot::Occupied<'a, R>, Rejection)>;
