use std::net;

use crate::{
    client::{EndpointSpec, build::Error},
    runtime::routing,
};

pub(in crate::client) enum Topology<A, R: routing::PeerRoute> {
    Flat(Box<[EndpointSpec<A>]>, R),
    Dense {
        paths: Box<[net::SocketAddr]>,
        auth: A,
        shards: routing::Count,
        capacity: usize,
    },
}

impl<A, R: routing::PeerRoute> Topology<A, R> {
    pub(in crate::client) fn dense(
        paths: Vec<net::SocketAddr>,
        auth: A,
        shards: routing::Count,
    ) -> Result<Self, Error> {
        let capacity = shards.dense_len(paths.len()).ok_or(Error::EmptyTopology)?;
        let last = routing::Shard::from_index((shards.get() - 1) as u8);
        R::from_shard(last).ok_or(Error::EmptyTopology)?;
        Ok(Self::Dense {
            paths: paths.into_boxed_slice(),
            auth,
            shards,
            capacity,
        })
    }

    pub(in crate::client) fn len(&self) -> usize {
        match self {
            Self::Flat(peers, _) => peers.len(),
            Self::Dense { capacity, .. } => *capacity,
        }
    }

    pub(in crate::client) fn peer(&self, index: usize) -> Option<(&net::SocketAddr, &A, R)> {
        match self {
            Self::Flat(peers, route) => peers
                .get(index)
                .map(|peer| (&peer.addr, &peer.authority, *route)),
            Self::Dense {
                paths,
                auth,
                shards,
                capacity: _,
            } => {
                let first = R::from_shard(routing::Shard::from_index(0))?;
                if first.shard().is_none() {
                    return Some((paths.get(index)?, auth, first));
                }
                let (shard, path) = shards.resolve(paths.len(), index)?;
                Some((paths.get(path)?, auth, R::from_shard(shard)?))
            }
        }
    }
}
