use crate::queue::{self, sealed::rows};
use dope_sys::{kernel, ring};

/// shuts down our side, or both
pub enum Shut {}

/// waits until the file is readable
pub enum Poll {}

impl rows::Kind for Shut {
    const OP: u8 = ring::raw::SHUTDOWN;
    type Args<'a> = ();
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<(), kernel::Error>;

    fn entry((): (), slot: queue::Slot<'_>) -> ring::raw::Entry {
        use libc::SHUT_WR;
        ring::raw::Entry {
            length: SHUT_WR.cast_unsigned(),
            ..slot.entry(ring::raw::SHUTDOWN)
        }
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.unit()
    }
}

impl rows::Kind for Poll {
    const OP: u8 = ring::raw::POLL;
    type Args<'a> = ();
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<(), kernel::Error>;

    fn entry((): (), slot: queue::Slot<'_>) -> ring::raw::Entry {
        use libc::POLLIN;
        ring::raw::Entry {
            options: POLLIN as u32,
            ..slot.entry(ring::raw::POLL)
        }
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.unit()
    }
}
