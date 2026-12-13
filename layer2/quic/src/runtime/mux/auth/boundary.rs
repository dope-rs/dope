use crate::{
    runtime::{
        mux::auth::{Owned, Pooled},
        routing::{Shard, lb},
    },
    wire::packet::cid,
};

pub trait Boundary {
    type Peer: Copy + Default;

    fn cipher(_: &Self::Peer) -> Option<&lb::Cipher> {
        None
    }

    fn matches<const RETRY: bool>(keys: &Self::Peer, shard: Option<Shard>, id: &cid::Id) -> bool {
        let Some(shard) = shard else {
            return true;
        };
        let actual = match Self::cipher(keys) {
            Some(cipher) => cipher.shard(id.as_slice()),
            None => Shard::from_bytes::<RETRY>(id.as_slice()),
        };
        actual == Some(shard)
    }
}

impl<R, E> Boundary for Owned<R, E> {
    type Peer = ();
}

impl<R, E> Boundary for Pooled<'_, R, E> {
    type Peer = ();
}

impl<'tls, R, E> Boundary for Pooled<'tls, R, E, true> {
    type Peer = Option<&'tls lb::Cipher>;

    fn cipher(keys: &Self::Peer) -> Option<&lb::Cipher> {
        *keys
    }
}
