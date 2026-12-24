use crate::queue::{self, sealed::rows};
use dope_sys::{
    ring,
    socket::{accept, addr},
};

/// a peer's address, read or written by the kernel
#[repr(C, align(4))]
#[derive(Clone, Copy, Debug)]
pub struct Peer {
    bytes: [u8; ring::NAME],
    len: libc::socklen_t,
}

impl Peer {
    pub const BLANK: Self = Self {
        bytes: [0; ring::NAME],
        len: ring::NAME as libc::socklen_t,
    };

    pub fn address(&self) -> Result<addr::Internet, addr::Error> {
        let len = self.bytes.len().min(self.len as usize);
        addr::Internet::parse(&self.bytes[..len])
    }
}

impl From<&addr::Internet> for Peer {
    fn from(address: &addr::Internet) -> Self {
        let mut peer = Self::BLANK;
        let address = address.as_addr();
        let bytes = address.as_bytes();
        peer.bytes[..bytes.len()].copy_from_slice(bytes);
        peer.len = bytes.len() as libc::socklen_t;
        peer
    }
}

/// accepts the next connection
pub enum Accept {}

impl rows::Kind for Accept {
    const OP: u8 = ring::raw::ACCEPT;
    type Args<'a> = &'a mut Peer;
    type To<'d> = (queue::Slot<'d>, queue::Slot<'d>);
    type Reply = Result<(), accept::Failure>;

    fn entry(peer: &mut Peer, (door, into): Self::To<'_>) -> ring::raw::Entry {
        ring::raw::Entry {
            address: peer.bytes.as_mut_ptr().expose_provenance() as u64,
            offset: (&raw mut peer.len).expose_provenance() as u64,
            index: into.place(),
            ..door.entry(ring::raw::ACCEPT)
        }
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.unit().map_err(accept::Failure::from)
    }
}

impl rows::Lend<Accept> for Peer {
    fn lend(&mut self) -> &mut Self {
        self.len = ring::NAME as libc::socklen_t;
        self
    }
}

/// connects to a peer
pub enum Connect {}

impl rows::Kind for Connect {
    const OP: u8 = ring::raw::CONNECT;
    type Args<'a> = &'a [u8];
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<(), dope_sys::socket::Connect>;

    fn entry(address: &[u8], slot: queue::Slot<'_>) -> ring::raw::Entry {
        ring::raw::Entry {
            address: address.as_ptr().expose_provenance() as u64,
            offset: address.len() as u64,
            ..slot.entry(ring::raw::CONNECT)
        }
    }

    fn reply(row: rows::Row) -> Self::Reply {
        row.0.unit().map_err(dope_sys::socket::Connect::from)
    }
}

impl rows::Lend<Connect> for Peer {
    fn lend(&mut self) -> &[u8] {
        let len = self.bytes.len().min(self.len as usize);
        &self.bytes[..len]
    }
}

impl rows::Lend<Connect> for crate::socket::Unix {
    fn lend(&mut self) -> &[u8] {
        self.0.as_addr().as_bytes()
    }
}
