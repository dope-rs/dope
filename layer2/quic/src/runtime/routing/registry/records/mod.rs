use crate::{proto::datagram::Size, runtime::brand};
use o3::{buffer, mem::slot};

use crate::proto::path::Peer;

use crate::conn::wire::path;
use crate::{conn, stream};
use conn::scope;
use path::local::Assigned;

mod raw;

pub(in crate::runtime) struct Slot<C, const DOMAIN: u8, B: stream::Recv, D: buffer::raw::Segment, T>
{
    pub(in crate::runtime) conn: conn::Connection<DOMAIN, B, D>,
    alias: slot::Storage<Assigned>,
    pub(in crate::runtime) tls: Option<T>,
    pub(in crate::runtime) connection: Option<C>,
    pub(in crate::runtime) peer_addr: Peer,
    pub(in crate::runtime) max_packet_bytes: Size,
    pub(in crate::runtime::routing::registry) flags: Flags,
}

pub(in crate::runtime::routing::registry) struct Flags {
    pub(in crate::runtime::routing::registry) notification: Notification,
    first_flush: bool,
    pub(in crate::runtime::routing::registry) stream_first: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::runtime) enum Notification {
    Pending,
    Ready,
    Retained,
}

impl<C, const DOMAIN: u8, B: stream::Recv, D: buffer::raw::Segment, T> Slot<C, DOMAIN, B, D, T> {
    pub(in crate::runtime) const fn is_first(&self) -> bool {
        self.flags.first_flush
    }

    pub(in crate::runtime) fn new(
        conn: conn::Connection<DOMAIN, B, D>,
        tls: Option<T>,
        app: C,
        peer: Peer,
        limit: Size,
    ) -> Self {
        Self {
            conn,
            alias: slot::Storage::new(()),
            tls,
            connection: Some(app),
            peer_addr: peer,
            max_packet_bytes: limit,
            flags: Flags {
                notification: Notification::Pending,
                first_flush: true,
                stream_first: false,
            },
        }
    }

    pub(in crate::runtime) fn access<'loan, const TRACK: bool>(
        &'loan mut self,
        brand: brand::Token<'loan>,
    ) -> Access<'loan, C, DOMAIN, B, D, T, TRACK> {
        Access {
            conn: scope::Access::new(self.conn.machine_mut(), brand),
            tls: &mut self.tls,
            connection: &mut self.connection,
            peer_addr: &mut self.peer_addr,
            notification: &mut self.flags.notification,
            max_packet_bytes: &mut self.max_packet_bytes,
            first_flush: &mut self.flags.first_flush,
        }
    }
}

pub(in crate::runtime) struct Access<
    'loan,
    C,
    const DOMAIN: u8,
    B: stream::Recv,
    D: buffer::raw::Segment,
    T,
    const TRACK: bool,
> {
    pub(in crate::runtime) conn: scope::Access<'loan, DOMAIN, B, TRACK, D>,
    pub(in crate::runtime) tls: &'loan mut Option<T>,
    pub(in crate::runtime) connection: &'loan mut Option<C>,
    pub(in crate::runtime) peer_addr: &'loan mut Peer,
    pub(in crate::runtime) notification: &'loan mut Notification,
    pub(in crate::runtime) max_packet_bytes: &'loan mut Size,
    pub(in crate::runtime) first_flush: &'loan mut bool,
}
