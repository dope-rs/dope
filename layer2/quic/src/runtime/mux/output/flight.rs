use crate::runtime::{Output, Queued, endpoint::Destination};
use dope::core::io::datagram::payload::Payload;
use o3::{
    base::{Either, marker::ThreadBound},
    buffer::{
        bytes::bounded::{Suffix, Value},
        storage,
    },
};
use std::{net::SocketAddr, num, slice};

pub struct Flight(pub(in crate::runtime) Queued);

impl Flight {
    pub(in crate::runtime) fn new(
        addr: SocketAddr,
        payload: Payload<Output>,
        opening: Option<super::Opening>,
    ) -> Self {
        Self((
            payload,
            Destination {
                addr,
                opening,
                _bound: ThreadBound::NEW,
            },
        ))
    }

    pub(in crate::runtime) fn plain(
        address: SocketAddr,
        payload: Value<storage::NonEmpty<Vec<u8>>>,
    ) -> Self {
        Self::new(
            address,
            Payload::from(payload.into_storage::<Vec<u8>>()).left(),
            None,
        )
    }

    pub(in crate::runtime) fn suffix(address: SocketAddr, payload: Value<Suffix>) -> Self {
        Self::new(address, Payload::from(payload).right().right(), None)
    }

    pub fn addr(&self) -> SocketAddr {
        self.0.1.addr
    }

    pub fn packet_count(&self) -> num::NonZero<usize> {
        self.0.0.packet_count().into()
    }

    pub fn byte_len(&self) -> usize {
        self.as_ref().len()
    }

    pub fn segments(&self) -> slice::Chunks<'_, u8> {
        self.as_ref().chunks(Self::segment_len(&self.0.0).get())
    }

    pub(in crate::runtime) fn segment_len(payload: &Payload<Output>) -> num::NonZero<usize> {
        payload
            .segment_size()
            .map_or(num::NonZero::<usize>::MAX, num::NonZero::<usize>::from)
    }

    pub(in crate::runtime) fn into_storage(self) -> Vec<u8> {
        Self::storage(self.0.0.into_payload().into_inner())
    }

    pub(in crate::runtime) fn storage(data: Output) -> Vec<u8> {
        match data {
            Either::Left(bytes) => bytes,
            Either::Right(Either::Left(batch)) => batch.into_inner(),
            Either::Right(Either::Right(suffix)) => suffix.into_storage(),
        }
    }
}

impl AsRef<[u8]> for Flight {
    fn as_ref(&self) -> &[u8] {
        self.0.0.as_ref()
    }
}

impl AsMut<[u8]> for Flight {
    fn as_mut(&mut self) -> &mut [u8] {
        self.0.0.as_mut()
    }
}
