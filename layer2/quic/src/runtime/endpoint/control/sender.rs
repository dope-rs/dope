use crate::{
    conn::{
        id,
        output::transmit::{self, packet::try_pooled},
        wire::path::local::routes,
    },
    errors,
    proto::datagram::{self, Sealed},
    runtime::{
        endpoint::{Endpoint, Interest, Native, SendError, native::buffers, owner, udp},
        mux::{auth, handler, router},
    },
    stream,
};
use o3::{buffer::Residency as _, mem};
use std::{num, pin, time};

/// Exclusive pooled-output admission retaining its endpoint and clock sample.
#[must_use = "a sender retains one vacant endpoint output position"]
pub struct Sender<
    'a,
    'd,
    'pool,
    const ID: u8,
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    M: auth::Mode<'d, ID, Identity = id::Driver<'d>>,
> {
    slot: buffers::Vacant<'a, Sealed<'pool>, Interest<'d, H, ID, B>>,
    mux: pin::Pin<&'a mut router::Router<'d, H, ID, B, M>>,
    now: time::Instant,
}

impl<'a, 'd, 'pool, const DOMAIN: u8, H, B, A> Sender<'a, 'd, 'pool, DOMAIN, H, B, A>
where
    H: handler::Handler<'d, DOMAIN, B, id::Driver<'d>>,
    B: stream::Recv,
    A: auth::Mode<'d, DOMAIN, Identity = id::Driver<'d>>,
{
    pub(crate) fn try_new<C, M: owner::Binding<'d, DOMAIN, Mode = A>, U: udp::Protocol>(
        endpoint: pin::Pin<
            &'a mut Endpoint<'d, DOMAIN, H, B, C, M, Native<'d, DOMAIN, H, B, Sealed<'pool>, U>>,
        >,
        now: time::Instant,
    ) -> Result<Self, SendError> {
        let host = endpoint.project();
        if host.mux.state.lifecycle.shutting_down {
            return Err(SendError::Closed);
        }
        Ok(Self {
            slot: host.transport.pooled.vacant().ok_or(SendError::Full)?,
            mux: host.mux,
            now,
        })
    }

    pub fn handler(&self) -> &H {
        self.mux.as_ref().get_ref().handler()
    }

    pub(crate) fn close(&mut self, handle: id::Handle<id::Driver<'d>, DOMAIN>) {
        let _ = router::Set::new(self.mux.as_mut().project().state, self.now).try_close(handle);
    }

    pub fn try_send(
        mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        packet: datagram::Packet<'pool>,
    ) -> Result<(), mem::Rejected<Self, errors::SendFailure<datagram::Packet<'pool>>>> {
        let state = self.mux.as_mut().project().state;
        let maximum = state.outgoing.bytes_capacity;
        if let Some(required) =
            num::NonZero::new(packet.resident()).filter(|required| required.get() > maximum)
        {
            let cause = datagram::Error::Resident { required, maximum };
            return Err(mem::Rejected::new(
                self,
                errors::SendFailure::Admission(packet, transmit::Admission::Datagram(cause)),
            ));
        }
        let index = match state.select(handle) {
            Ok(index) => index,
            Err(errors::Access::Closed | errors::Access::InvalidHandle) => {
                return Err(mem::Rejected::new(
                    self,
                    errors::SendFailure::Closed(packet),
                ));
            }
        };
        let peer;
        let result = {
            let storage =
                &mut unsafe { state.table.registry.entries.get_unchecked_mut(index.get()) }.value;
            let slot: &mut routes::Slot<'d, H::Connection, DOMAIN, B, A::Session> =
                unsafe { mem::raw::Storage::project_mut(storage) };
            peer = slot.peer_addr;
            let mtu = slot.max_packet_bytes.get() as usize;
            try_pooled(&mut slot.conn, packet, self.now, mtu, peer)
        };
        state
            .table
            .settle(&mut state.binding, index, self.now, None);
        let packet = match result {
            Ok(sent) => sent,
            Err(error) => return Err(mem::Rejected::new(self, error)),
        };
        self.slot.insert((peer.addr(), buffers::Entry { packet }));
        Ok(())
    }
}
