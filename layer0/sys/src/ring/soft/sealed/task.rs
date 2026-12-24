use crate::{
    kernel,
    ring::{self, soft},
};

/// an entry that may wait, and how much of its train has left
pub(super) struct Task {
    pub(super) taken: soft::Taken,
    pub(super) done: u32,
}

impl From<soft::Taken> for Task {
    fn from(taken: soft::Taken) -> Self {
        Self { taken, done: 0 }
    }
}

impl Task {
    pub(super) fn way(&self) -> Option<soft::Way> {
        use crate::ring::raw::{
            ACCEPT, CONNECT, Entry, POLL, RECV, RECVMSG, SEND, SENDMSG, TABLE, WRITE,
        };
        use libc::MSG_DONTWAIT;
        let entry = Entry::from(&self.taken);
        if entry.flags & TABLE == 0 {
            return None;
        }
        match entry.code {
            ACCEPT | POLL | RECV | RECVMSG => Some(soft::Way::In),
            SEND | SENDMSG if entry.options & MSG_DONTWAIT.cast_unsigned() != 0 => None,
            CONNECT | SEND | SENDMSG | WRITE => Some(soft::Way::Out),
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
