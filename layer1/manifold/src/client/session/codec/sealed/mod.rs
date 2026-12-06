use crate::client::session::codec::Exact;

pub(super) mod source;

pub(in crate::client) enum Received<'d, P, C> {
    /// An empty source has no nonzero prefix to consume.
    Vacant(&'d [u8; 0]),
    Staged {
        proof: P,
        pending: Option<C>,
        target: Option<Exact>,
    },
    Chunk {
        chunk: C,
        active: bool,
    },
}
