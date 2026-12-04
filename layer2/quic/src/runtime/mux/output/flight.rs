use crate::wire::packet::long::retry;
use dope::core::{driver::route, io::datagram};
use dope::manifold::network::datagram::{
    RejectCause,
    send::{self, owners},
    socket,
};
use o3::{
    base::marker::ThreadBound,
    buffer::{self, bytes::bounded::Value, storage},
    mem,
};
use std::{net::SocketAddr, num, pin, slice};

pub struct Flight {
    address: SocketAddr,
    payload: Kind,
    _bound: ThreadBound,
}

enum Kind {
    Suffix(Value<retry::Suffix>),
    Admitted(datagram::raw::Payload<Vec<u8>>),
}

impl Flight {
    pub(in crate::runtime) fn plain(
        address: SocketAddr,
        payload: Value<storage::NonEmpty<Vec<u8>>>,
    ) -> Self {
        Self::admitted(
            address,
            datagram::raw::Payload::from(payload.into_storage()),
        )
    }

    pub(in crate::runtime) fn admitted(
        address: SocketAddr,
        payload: datagram::raw::Payload<Vec<u8>>,
    ) -> Self {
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

    pub(in crate::runtime) fn send<'d, const ID: u8, B>(
        self,
        mut socket: pin::Pin<&mut socket::raw::State<'d, route::KeyTag<ID>, B, send::Plain>>,
    ) -> Result<owners::Queued<'d, route::KeyTag<ID>>, (Self, RejectCause)>
    where
        B: buffer::raw::Source,
        retry::Suffix: mem::raw::Convert<B>,
        Vec<u8>: mem::raw::Convert<B>,
    {
        let Self {
            address, payload, ..
        } = self;
        match payload {
            Kind::Suffix(value) => socket
                .as_mut()
                .sender_mut()
                .payload(datagram::raw::Payload::from(value), address)
                .map_err(|rejected| {
                    let (value, cause) = rejected.into_parts();
                    (Self::suffix(address, value.into_payload()), cause)
                }),
            Kind::Admitted(value) => socket
                .as_mut()
                .sender_mut()
                .payload(value, address)
                .map_err(|rejected| {
                    let (value, cause) = rejected.into_parts();
                    (Self::admitted(address, value), cause)
                }),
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
        self.as_ref().len()
    }

    pub fn segments(&self) -> slice::Chunks<'_, u8> {
        self.as_ref().chunks(self.segment_len().get())
    }

    pub(in crate::runtime) fn segment_len(&self) -> num::NonZero<usize> {
        self.segment_size().map_or(num::NonZero::<usize>::MAX, num::NonZero::<usize>::from)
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

impl AsRef<[u8]> for Flight {
    fn as_ref(&self) -> &[u8] {
        match &self.payload {
            Kind::Suffix(payload) => payload.as_ref(),
            Kind::Admitted(payload) => payload.as_ref(),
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
