use crate::proto::path::Peer;
use std::time;

use crate::{conn, errors, proto::datagram, runtime::mux, stream};
use conn::id;
use mux::{auth, handler, protocol};

impl<'a, 'tls, 'd, H, const DOMAIN: u8, B, A> protocol::Io<'a, 'tls, 'd, H, DOMAIN, B, A>
where
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    B: stream::Recv,
{
    pub(crate) fn try_send(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        data: Vec<u8>,
        now: time::Instant,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        self.mux
            .as_mut()
            .project()
            .state
            .external(handle, now, |slot| match slot {
                Ok(mut slot) => slot.conn.datagrams().try_send(data),
                Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                    Err(errors::SendFailure::Closed(data))
                }
            })
    }

    pub(crate) fn try_packet<'pool>(
        &mut self,
        handle: id::Handle<A::Identity, DOMAIN>,
        packet: datagram::Packet<'pool>,
        now: time::Instant,
    ) -> Result<(Peer, datagram::Sealed<'pool>), errors::SendFailure<datagram::Packet<'pool>>> {
        self.mux
            .as_mut()
            .project()
            .state
            .external(handle, now, |slot| {
                let mut slot = match slot {
                    Ok(slot) => slot,
                    Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                        return Err(errors::SendFailure::Closed(packet));
                    }
                };
                let peer = *slot.peer_addr;
                let mtu = slot.max_packet_bytes.get() as usize;
                let packet = slot.conn.output().try_packet_to(packet, now, mtu, peer)?;
                Ok((peer, packet))
            })
    }
}
