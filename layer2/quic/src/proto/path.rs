use crate::conn::output::{
    Activity, AmpSent,
    transmit::{Admission, packet},
};
use crate::conn::wire::packet::Destination;
use crate::proto::datagram;
use dope::core::io::datagram::payload::Wire as _;
use std::{net, num::NonZero};

use crate::security::relay::Ticket;

/// One physical destination and its exact opaque return route.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct Peer {
    address: net::SocketAddr,
    ticket: Option<Ticket>,
}

impl Peer {
    pub const fn relayed(address: net::SocketAddr, ticket: Ticket) -> Self {
        Self {
            address,
            ticket: Some(ticket),
        }
    }

    pub const fn addr(self) -> net::SocketAddr {
        self.address
    }

    pub(crate) const fn socket_addr(&self) -> &net::SocketAddr {
        &self.address
    }

    pub const fn ticket(&self) -> Option<&Ticket> {
        self.ticket.as_ref()
    }

    pub(crate) const fn is_relayed(self) -> bool {
        self.ticket.is_some()
    }
}

impl From<net::SocketAddr> for Peer {
    fn from(address: net::SocketAddr) -> Self {
        Self {
            address,
            ticket: None,
        }
    }
}

impl Destination for Peer {
    fn select(active: &Self, selected: Option<&Peer>) -> Self {
        selected.copied().unwrap_or(*active)
    }

    fn max_payload(&self) -> NonZero<u16> {
        NonZero::<u16>::MIN
            .saturating_add(self.address.maximum().get() - self.overhead() as u16 - 1)
    }

    fn overhead(&self) -> usize {
        if self.is_relayed() { Ticket::LEN } else { 0 }
    }

    fn prefix(&self) -> &[u8] {
        match &self.ticket {
            Some(ticket) => ticket.as_bytes(),
            None => &[],
        }
    }

    fn address(&self) -> Option<net::SocketAddr> {
        Some(self.addr())
    }

    fn admit<P>(
        &self,
        activity: &Activity,
        bytes: NonZero<usize>,
    ) -> Result<AmpSent, Admission<P>> {
        self.addr()
            .try_extent(bytes, self.overhead())
            .map_err(|cause| Admission::Datagram(datagram::Error::Extent(cause)))?;
        packet::admit(activity, bytes, self.overhead())
    }
}
