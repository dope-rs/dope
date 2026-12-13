use std::os::fd;

use crate::{
    store::{change::Interest, table::Files},
    table::{self, Error},
};
use dope_sys::io::reactor::ready::Failure;

pub mod delivery;
mod poll;
pub mod store;

pub use poll::Poll;

pub(crate) fn acquire<'a, S: table::Slots, P: Poll<S>, const FILTER: i16>(
    files: &'a mut Files<S>,
    poll: &mut P,
    slot: S::Physical,
    op: <P::Failure as Failure>::Operation,
) -> Option<(fd::BorrowedFd<'a>, Interest<'a, S, FILTER>)> {
    if poll.is_failed() {
        return None;
    }
    match files.output(slot) {
        Ok(file) => Some(file),
        Err(error) => {
            poll.fail(match error {
                Error::Missing(cause) => P::Failure::missing(op, cause),
                Error::Index(error) => error.into(),
            });
            None
        }
    }
}

/// One syscall's bounded receipt storage, shared by its native input and output.
pub const RECEIPTS: usize = 64;

/// Every failure issued by one retirement attempt, in receipt order.
#[derive(Debug)]
pub struct Failures<F> {
    pub first: F,
    pub rest: [Option<F>; RECEIPTS - 1],
}

impl<F> From<F> for Failures<F> {
    fn from(first: F) -> Self {
        Self {
            first,
            rest: [const { None }; RECEIPTS - 1],
        }
    }
}
