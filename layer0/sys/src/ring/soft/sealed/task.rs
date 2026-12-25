use crate::{
    kernel,
    ring::{self, soft},
};

/// an entry that may wait, and how much of its train has left
pub(super) struct Task {
    pub(super) taken: soft::Taken,
    pub(super) done: u32,
}

/// marks a descriptor that no table holds; of a slot this bit is a sign, and never set
const PLAIN: u32 = 1 << 31;

impl From<soft::Taken> for Task {
    fn from(taken: soft::Taken) -> Self {
        Self { taken, done: 0 }
    }
}

impl Task {
    /// what an event says of whom it is for: the slot, or the marked descriptor
    pub(super) fn word(&self) -> u32 {
        let entry = ring::raw::Entry::from(&self.taken);
        let mark = if entry.flags & ring::raw::TABLE == 0 {
            PLAIN
        } else {
            0
        };
        entry.file.cast_unsigned() | mark
    }

    /// the word that its return will have
    pub(super) fn asks(&self) -> u64 {
        ring::raw::Entry::from(&self.taken).word
    }

    pub(super) fn way(&self) -> Option<soft::Way> {
        use crate::ring::raw::{ACCEPT, CONNECT, POLL, READ, RECV, RECVMSG, SEND, SENDMSG, WRITE};
        use libc::MSG_DONTWAIT;
        let entry = ring::raw::Entry::from(&self.taken);
        match entry.code {
            READ => Some(soft::Way::In),
            CONNECT | WRITE => Some(soft::Way::Out),
            _ if entry.flags & ring::raw::TABLE == 0 => None,
            ACCEPT | POLL | RECV | RECVMSG => Some(soft::Way::In),
            SEND | SENDMSG if entry.options & MSG_DONTWAIT.cast_unsigned() != 0 => None,
            SEND | SENDMSG => Some(soft::Way::Out),
            _ => None,
        }
    }

    pub(super) fn answer(
        self,
        done: Result<(u32, u32), kernel::Error>,
    ) -> (Option<ring::raw::Return>, Option<Self>) {
        let (value, flags) = match done {
            Ok((count, flags)) => (count.cast_signed(), flags),
            Err(cause) => {
                use std::num::NonZeroI32;
                (-NonZeroI32::from(cause).get(), 0)
            }
        };
        let (row, rest) = self.taken.answer(value, flags);
        (row, rest.map(Self::from))
    }
}
