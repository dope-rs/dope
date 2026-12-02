use crate::runtime::endpoint;
use crate::wire::packet::long::retry;
use dope::core::{driver::route, io::datagram::Payload};
use dope::manifold::network::datagram::{
    self,
    send::{self, owners},
};
use o3::{
    base::marker::ThreadBound,
    buffer::{self, bytes::bounded::Value, storage},
};
use std::{net::SocketAddr, num, pin};

pub struct Flight {
    address: SocketAddr,
    payload: Kind,
    _bound: ThreadBound,
}

enum Kind {
    Suffix(Value<retry::Suffix>),
    Admitted(Payload<Vec<u8>>),
}

impl Flight {
    pub(in crate::runtime) fn plain(
        address: SocketAddr,
        payload: Value<storage::NonEmpty<Vec<u8>>>,
    ) -> Self {
        Self::admitted(address, Payload::from(payload.into_storage()))
    }

    pub(in crate::runtime) fn admitted(address: SocketAddr, payload: Payload<Vec<u8>>) -> Self {
        Self {
            address,
            payload: Kind::Admitted(payload),
            _bound: ThreadBound::NEW,
        }
    }

    pub(in crate::runtime) fn suffix(address: SocketAddr, payload: Value<retry::Suffix>) -> Self {
        Self {
            address,
            payload: Kind::Suffix(payload),
            _bound: ThreadBound::NEW,
        }
    }

    pub(in crate::runtime) fn send<'d, const ID: u8, Q>(
        self,
        mut socket: pin::Pin<
            &mut datagram::Socket<'d, route::KeyTag<ID>, endpoint::Payload<Q>, send::Plain>,
        >,
    ) -> Result<owners::Queued<'d, route::KeyTag<ID>>, (Self, datagram::RejectCause)>
    where
        Q: buffer::Residency + buffer::raw::Source,
    {
        let Self {
            address, payload, ..
        } = self;
        match payload {
            Kind::Suffix(value) => socket
                .as_mut()
                .queue_payload(Payload::from(value), address)
                .map_err(|rejected| {
                    let (value, cause) = rejected.into_parts();
                    (Self::suffix(address, value.into_payload()), cause)
                }),
            Kind::Admitted(value) => {
                socket
                    .as_mut()
                    .queue_payload(value, address)
                    .map_err(|rejected| {
                        let (value, cause) = rejected.into_parts();
                        (Self::admitted(address, value), cause)
                    })
            }
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.address
    }

    pub fn packet_count(&self) -> num::NonZero<usize> {
        match &self.payload {
            Kind::Suffix(_) => num::NonZero::<usize>::MIN,
            Kind::Admitted(payload) => payload.packet_count().into(),
        }
    }

    pub fn byte_len(&self) -> usize {
        match &self.payload {
            Kind::Suffix(payload) => payload.as_ref().len(),
            Kind::Admitted(payload) => payload.as_ref().len(),
        }
    }

    pub(in crate::runtime) fn resident(&self) -> usize {
        use buffer::Residency as _;
        match &self.payload {
            Kind::Suffix(payload) => payload.resident(),
            Kind::Admitted(payload) => payload.resident(),
        }
    }

    pub(in crate::runtime) fn into_storage(self) -> Vec<u8> {
        match self.payload {
            Kind::Suffix(payload) => payload.into_inner().into_storage(),
            Kind::Admitted(payload) => payload.into_payload().into_inner(),
        }
    }

    pub(in crate::runtime) const fn segment_size(&self) -> Option<num::NonZero<u16>> {
        match &self.payload {
            Kind::Admitted(payload) => payload.segment_size(),
            Kind::Suffix(_) => None,
        }
    }
}

impl AsMut<[u8]> for Flight {
    fn as_mut(&mut self) -> &mut [u8] {
        match &mut self.payload {
            Kind::Suffix(payload) => payload.as_mut(),
            Kind::Admitted(payload) => payload.as_mut(),
        }
    }
}

impl crate::runtime::Gso<'_> {
    pub(in crate::runtime) fn finish(mut self, address: SocketAddr) -> usize {
        self.seal();
        let payload = match self.batch.finish() {
            Err(bytes) => {
                self.slot.recycle(bytes);
                return 0;
            }
            Ok(payload) => payload,
        };
        self.slot.commit(Flight::admitted(address, payload)).get()
    }
}
