use crate::queue;
use dope_sys::ring;

mod asks;
mod bound;
mod lane;
mod lease;
mod loan;
mod loans;
mod peer;

pub use asks::{Poll, Shut};
pub use bound::{Bound, Set, Untaken};
pub use lane::Lane;
pub use lease::Lease;
pub use loan::Loan;
pub use loans::Loans;
pub use peer::{Accept, Connect, Peer};

const SHIFT: u32 = 48;
const MASK: u64 = (1 << SHIFT) - 1;

/// a return taken out of the ring
pub struct Row(pub(crate) ring::raw::Return, ());

impl Row {
    /// set in an operation that lends the memory of its row
    pub(crate) const LENT: u8 = (ring::raw::LENT >> SHIFT) as u8;
    /// tells apart two kinds with the same opcode
    pub(crate) const TWIN: u8 = 64;

    pub(in crate::queue) fn take(head: ring::raw::Head<'_>) -> (Self, ring::raw::Entries<'_>) {
        let (row, entries) = head.take();
        (Self(row, ()), entries)
    }

    pub(in crate::queue) const fn note(&self) -> u32 {
        self.0.word as u32
    }
}

pub(in crate::queue) const fn whose(row: &ring::raw::Return) -> u16 {
    (row.word >> SHIFT) as u16
}

/// whether this answers a `K` of field `F`
pub(in crate::queue) const fn belongs<F: queue::Field, K: Kind>(row: &ring::raw::Return) -> bool {
    whose(row) == const { tag::<F>(K::OP) }
}

#[cold]
pub(in crate::queue) fn stray(row: &ring::raw::Return) -> ! {
    use dope_sys::kernel::raw::Native;
    Native::invalid(format_args!("stray {row:x?}"))
}

/// one kind of request: what it borrows, its entry, and how its completion is read
pub trait Kind: Sized {
    const OP: u8;
    type Args<'a>;
    type To<'d>;
    type Reply;

    fn entry(args: Self::Args<'_>, to: Self::To<'_>) -> ring::raw::Entry;
    fn reply(row: Row) -> Self::Reply;
}

/// something that lies in one row of a lane
pub(in crate::queue::sealed) trait Place<T> {
    fn addr(&self) -> usize;
}

/// what a row lends to a request of this kind
pub trait Lend<K: Kind> {
    fn lend(&mut self) -> K::Args<'_>;
}

const fn tag<F: queue::Field>(op: u8) -> u16 {
    u16::from_le_bytes([op, F::ID])
}

pub(in crate::queue) const fn word<F: queue::Field>(op: u8, payload: u64) -> u64 {
    (tag::<F>(op) as u64) << SHIFT | payload
}
