use dope_quic::runtime::mux::{
    Disposition,
    handler::{Change, Interest},
};
use dope_test::harness::observe::VecCellExt as _;
use std::cell::Cell;

pub(crate) mod drive;
pub mod mux;
pub mod openssl;
pub mod owners;
pub mod peers;

pub(crate) fn established<H, T>(out: &mut Vec<H>, handle: H, change: Change<T>) -> Disposition {
    if let Change::Established(_) = change {
        out.push(handle);
    }
    Disposition::Accept
}

pub(crate) fn established_cell<H, T>(
    out: &Cell<Vec<H>>,
    handle: H,
    change: Change<T>,
) -> Disposition {
    if let Change::Established(_) = change {
        out.push(handle);
    }
    Disposition::Accept
}

pub(crate) fn ready<H, T>(out: &mut Option<H>, handle: H, change: Change<T>) -> Disposition {
    if let Change::Established(_) = change {
        *out = Some(handle);
    }
    Disposition::Accept
}

pub(crate) fn is_observed<const QUEUED: bool>(interest: Interest) -> bool {
    match interest {
        Interest::Transmit | Interest::Socket => true,
        Interest::Queued => QUEUED,
        Interest::Flight | Interest::Endpoint => false,
    }
}
