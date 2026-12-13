use o3::base::cell::region::Identity;

use std::mem;

use crate::conn::scope::Access;
use crate::conn::stream::{recv::credit, resident::slot::store::recv::map};
use crate::stream;

/// A receive buffer retaining stream and connection flow-control credit in one scope.
#[must_use = "receive credit remains held until this value is released"]
pub struct Held<'conn, B: stream::Recv, Z = ()> {
    held: map::Held<B>,
    brand: Identity<'conn, 0, Z>,
}

impl<'conn, B: stream::Recv, Z> Held<'conn, B, Z> {
    pub(in crate::conn) fn new(held: map::Held<B>, brand: Identity<'conn, 0, Z>) -> Self {
        Self { held, brand }
    }

    pub fn into_parts(self) -> (B, credit::Credit<'conn, true, Z>) {
        let (buffer, credit) = self.held.into_parts();
        (buffer, credit::Credit::new(self.brand, credit))
    }

    pub fn release<'d, const DOMAIN: u8, const TRACKED: usize>(
        self,
        streams: &mut Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
    ) -> B {
        let (buffer, credit) = self.into_parts();
        credit.release(streams);
        buffer
    }
}

impl<B: stream::Recv, Z> AsRef<[u8]> for Held<'_, B, Z> {
    fn as_ref(&self) -> &[u8] {
        self.held.as_ref()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// A detached capability was rebound to a different connection.
    ForeignConnection,
}

#[derive(Debug)]
pub enum ReleaseError<T> {
    ForeignConnection(T),
}

impl<T> ReleaseError<T> {
    pub fn kind(&self) -> ErrorKind {
        match self {
            Self::ForeignConnection(_) => ErrorKind::ForeignConnection,
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Held<'static, Vec<u8>>>()
            == mem::size_of::<Vec<u8>>() + 2 * mem::size_of::<u64>()
    );
};
