use dope_core::driver::schedule::ready::Retained;
use dope_net::link::egress::{self, create, lane};
use o3::depot::{arena::linked::row::Ends, queue::pool::fair::credit};
use std::{marker::PhantomData, mem::MaybeUninit};

use crate::network::conn::egress::metadata;

pub struct Ready<'d>(PhantomData<fn(&'d ()) -> &'d ()>);

pub trait Access<'d>: Sized {
    type Book: credit::Book<'d, Ends>;
    type Tag<K: Copy>: Copy;

    fn tag<K: Copy>(value: K) -> Self::Tag<K>;
}

impl<'d> Access<'d> for metadata::Local {
    type Book = credit::Accounts<Ends>;
    type Tag<K: Copy> = K;

    fn tag<K: Copy>(value: K) -> K {
        value
    }
}

impl<'d> Access<'d> for Ready<'d> {
    type Book = credit::WaitList<'d, Retained<'d>, credit::Accounts<Ends>>;
    type Tag<K: Copy> = MaybeUninit<K>;

    fn tag<K: Copy>(value: K) -> MaybeUninit<K> {
        MaybeUninit::new(value)
    }
}

impl Ready<'_> {
    pub(crate) fn error(lanes: lane::Capacity, cause: credit::Setup) -> create::Error {
        let stride = match cause {
            credit::Setup::Allocation(error) => return create::Error::Allocation(error.into()),
            credit::Setup::Layout { stride } => stride,
        };
        create::Error::Wait(match stride.checked_mul(lanes.count().get()) {
            None => create::WaitLayout::Product { lanes, stride },
            Some(size) => create::WaitLayout::Limit {
                lanes,
                size,
                maximum: isize::MAX as usize,
            },
        })
    }
}

pub(crate) fn balance([entries, resident]: [u32; 2]) -> egress::Credit {
    egress::Credit::new(
        egress::Entries::new(entries),
        egress::Resident::new(resident),
    )
}

pub(crate) fn error(
    lane: lane::Lane,
    amount: [u32; 2],
    cause: credit::Admission,
) -> egress::Admission {
    let ask = balance(amount);
    match cause {
        credit::Admission::Busy => egress::Admission::Busy {
            lane,
            requested: ask,
        },
        credit::Admission::Queued { demand } => egress::Admission::Queued {
            lane,
            requested: ask,
            demand: balance(demand),
        },
        credit::Admission::Credit(cause) => egress::Admission::Credit {
            lane,
            requested: ask,
            cause,
        },
    }
}
