use crate::queue::sealed::slots;

mod sealed;

pub use sealed::{
    basin::{Basin, Came, Next, Pick, Picked, Window},
    cargo::{Cargo, Haul},
    groups::{Group, Packets},
    pages::{
        Full, Half, Inbox, Input, Packet, Page, Pages, Pool, Recv, Room, Send, Space, Step, Torn,
    },
    ring::{Batch, Files, Handed, Ring, Slot, Start},
    rows::{Accept, Bound, Connect, Lane, Lease, Loan, Loans, Peer, Poll, Set, Shut, Untaken},
    slots::{Event, Flight, Opened, Receipt, Slots},
    wave::{Berth, Hold, Load, Now, Short, Wave},
};

pub(crate) use sealed::rows::{Kind, Lend, Row};

/// how many requests there is room for
pub trait Count: slots::Sealed {
    const N: u32;
}

/// room for at least one
pub trait More: Count {
    type Less: Count;
}

pub enum Zero {}

pub enum One {}

pub enum Two {}

pub enum Three {}

impl Count for Zero {
    const N: u32 = 0;
}

impl<C: More + slots::Sealed> Count for C {
    const N: u32 = C::Less::N + 1;
}

impl More for One {
    type Less = Zero;
}

impl More for Two {
    type Less = One;
}

impl More for Three {
    type Less = Two;
}

/// who a request belongs to; leased once per ring
pub trait Field {
    const ID: u8;
}

/// a field whose page halves may be in flight at once
pub trait Own: Field {}

/// a field whose windows and answers hold `SIZE` bytes
pub trait Size: Field {
    const SIZE: usize;
}

/// a field that is only its number
pub struct Tag<const ID: u8>;

impl<const ID: u8> Field for Tag<ID> {
    const ID: u8 = ID;
}

impl<const ID: u8> Own for Tag<ID> {}
