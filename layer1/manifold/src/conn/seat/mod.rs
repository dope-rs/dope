use crate::{conn, io, keep};
use dope::{queue, timer};
use dope_sys::ring;
use o3::{data::bytes, store::slot};
use std::{marker, mem};

mod fly;
mod landed;
mod landing;
mod lent;
pub(crate) mod own;
mod owned;
mod pair;
pub(crate) mod pick;
mod place;
pub(crate) mod sealed;
mod seats;
mod site;
mod tally;
mod turns;
mod windows;
mod wires;

pub(crate) use fly::Fly;
pub(crate) use landed::{Landed, stay::Stay};
pub(crate) use landing::Landing;
pub(crate) use lent::Lent;
pub(crate) use own::Rx;
pub(crate) use owned::Owned;
pub(crate) use pair::Pair;
pub(crate) use place::Place;
pub(crate) use seats::{Seats, Spare, Stock};
pub(crate) use site::Site;
pub(crate) use tally::{Tally, line::Line};
pub(crate) use turns::Turns;
pub(crate) use windows::Windows;
pub(crate) use wires::Wires;

/// what a turn wants next; `None`: it had no room to run
pub(crate) type Next<E> = Result<Option<io::Step>, io::Cause<E>>;

/// a message in progress: its due, wire state and progress
pub(crate) struct Guest<T> {
    pub(crate) until: timer::Due,
    pub(crate) own: T,
    pub(crate) message: keep::Message,
}

impl<T: Default> From<keep::Far> for Guest<T> {
    fn from(far: keep::Far) -> Self {
        Self {
            until: timer::Due::NONE,
            own: T::default(),
            message: far.into(),
        }
    }
}

/// an occupied seat
pub(crate) type Taken<'d, P, S> =
    Box<slot::Lodge<Guest<<S as Seats<'d, P>>::Own>, <P as io::Protocol<'d>>::Work>>;

/// a free seat; its work is kept for reuse
type Bare<'d, P, S> = Box<
    slot::Lodge<mem::MaybeUninit<Guest<<S as Seats<'d, P>>::Own>>, <P as io::Protocol<'d>>::Work>,
>;

pub(crate) enum Out<L> {
    Text(conn::Kept),
    Load(bytes::Rest<L>),
}

impl<L: AsRef<[u8]>> AsRef<[u8]> for Out<L> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_ref(),
            Self::Load(rest) => rest.as_ref(),
        }
    }
}

struct Loads<'d, F, L>(marker::PhantomData<queue::Cargo<'d, F, Out<L>>>);

impl<'d, F: queue::Field, L: AsRef<[u8]>> Iterator for Loads<'d, F, L> {
    type Item = queue::Cargo<'d, F, Out<L>>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(queue::Cargo::BLANK)
    }
}

pub(crate) struct Stack<'d, N, F, L> {
    lane: queue::Lane<'d, N, queue::Cargo<'d, F, Out<L>>>,
    loans: queue::Loans<'d, N, queue::Cargo<'d, F, Out<L>>, Loads<'d, F, L>>,
    owners: Vec<u32>,
    spare: Vec<queue::Loan<'d, N, queue::Cargo<'d, F, Out<L>>>>,
}

impl<'d, N: queue::Field, F: queue::Own, L: AsRef<[u8]>> Stack<'d, N, F, L> {
    fn home(&self, receipt: queue::Receipt<'_, 'd, N, queue::Haul>) -> (u32, Landing<'d, N, F, L>) {
        let (cargo, sent, _) = self.lane.settle(receipt);
        (self.owner(&cargo), Landing { cargo, sent })
    }
}

impl<'d, N: queue::Field, F: queue::Field, L: AsRef<[u8]>> Stack<'d, N, F, L> {
    fn new(
        field: queue::Lease<'d, N>,
        rows: &'d mut [mem::MaybeUninit<queue::Cargo<'d, F, Out<L>>>],
    ) -> Self {
        let count = rows.len();
        let (lane, loans) = field.lane(rows, Loads(marker::PhantomData));
        Self {
            lane,
            loans,
            owners: Vec::with_capacity(count),
            spare: Vec::with_capacity(count),
        }
    }

    fn take(&mut self, row: u32) -> queue::Loan<'d, N, queue::Cargo<'d, F, Out<L>>> {
        if let Some(cargo) = self.spare.pop() {
            self.owners[self.lane.index(&cargo) as usize] = row;
            return cargo;
        }
        let Some(cargo) = self.loans.next() else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("cargo for row {row}"))
        };
        self.owners.push(row);
        cargo
    }

    fn give(&mut self, cargo: queue::Loan<'d, N, queue::Cargo<'d, F, Out<L>>>) {
        self.spare.push(cargo);
    }

    fn owner(&self, cargo: &queue::Loan<'d, N, queue::Cargo<'d, F, Out<L>>>) -> u32 {
        self.owners[self.lane.index(cargo) as usize]
    }
}

fn advance(left: &mut u32, sent: u32, tx: u32) -> Stay {
    if sent < *left {
        *left -= sent;
        Stay::Old
    } else {
        *left = tx - (sent - *left) % tx;
        Stay::New
    }
}

fn failed(error: ring::Transfer) -> Landed {
    match error {
        ring::Transfer::Closed(code) | ring::Transfer::Failed(code) => Landed::Lost(code),
    }
}
