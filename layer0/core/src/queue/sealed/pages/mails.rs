use crate::queue::{
    self,
    sealed::{groups::vector, rows},
};
use dope_sys::{ring, socket::addr};

const HEAD: &libc::msghdr = &libc::msghdr {
    msg_namelen: ring::NAME as libc::socklen_t,
    ..vector::EMPTY
};

/// a multishot receive of datagrams
pub enum Inbox {}

impl rows::Kind for Inbox {
    const OP: u8 = ring::raw::RECVMSG;
    type Args<'a> = u8;
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, ring::Inbound>;

    fn entry(group: u8, slot: queue::Slot<'_>) -> ring::raw::Entry {
        use dope_sys::ring::raw::{MANY, SELECT};
        use std::ptr::from_ref;
        let mut entry = slot.entry(ring::raw::RECVMSG);
        entry.flags |= SELECT;
        entry.priority = MANY;
        entry.length = 1;
        entry.group = group.into();
        entry.address = from_ref(HEAD).expose_provenance() as u64;
        entry
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.count().map_err(ring::Inbound::from)
    }
}

/// a datagram without a readable sender, or cut short
#[derive(Debug, Eq, PartialEq)]
pub enum Torn {
    Address(addr::Error),
    Long,
}

/// one datagram and its sender
pub struct Packet<'d, F> {
    pub note: u32,
    pub from: Result<addr::Internet, Torn>,
    pub page: queue::Loan<'d, F, queue::Page<'d>>,
}

/// whether the receive goes on
pub enum Step<'d, F> {
    More(Packet<'d, F>),
    Last(u32, Result<Option<Packet<'d, F>>, ring::Inbound>),
}

impl<'d, F: queue::Field> Packet<'d, F> {
    pub(super) fn read(note: u32, mut page: queue::Loan<'d, F, queue::Page<'d>>) -> Self {
        use libc::{MSG_CTRUNC, MSG_TRUNC};
        let head = page.input().take(ring::HEAD);
        let words = head.as_chunks::<4>().0;
        let from = if i32::from_ne_bytes(words[3]) & (MSG_TRUNC | MSG_CTRUNC) != 0 {
            Err(Torn::Long)
        } else {
            use dope_sys::ring::WORDS;
            let actual = u32::from_ne_bytes(words[0]) as usize;
            head[WORDS..]
                .get(..actual)
                .ok_or(addr::Error::Storage {
                    actual,
                    capacity: ring::NAME,
                })
                .and_then(addr::Internet::parse)
                .map_err(Torn::Address)
        };
        Self { note, from, page }
    }
}
