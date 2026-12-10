use std::net;

use crate::{
    client::{
        EndpointSpec,
        build::{Dense, Error},
    },
    runtime::routing,
};

pub(in crate::client) enum Topology<A, R: routing::PeerRoute> {
    Flat(Box<[EndpointSpec<A>]>, R),
    Dense {
        paths: Box<[net::SocketAddr]>,
        auth: A,
        layout: routing::Layout,
    },
}

impl<A, R: routing::PeerRoute> Topology<A, R> {
    pub(in crate::client) fn dense(
        paths: Vec<net::SocketAddr>,
        auth: A,
        shards: impl Dense<A, Route = R>,
    ) -> Result<Self, Error> {
        let layout = shards
            .count()
            .layout(paths.len())
            .ok_or(Error::EmptyTopology)?;
        Ok(Self::Dense {
            paths: paths.into_boxed_slice(),
            auth,
            layout,
        })
    }

    pub(in crate::client) fn len(&self) -> usize {
        match self {
            Self::Flat(peers, _) => peers.len(),
            Self::Dense { layout, .. } => layout.capacity(),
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
                layout,
            } => {
                let first = R::from_shard(routing::Shard::from_index(0))?;
                if first.shard().is_none() {
                    return Some((paths.get(index)?, auth, first));
                }
                let (shard, path) = layout.resolve(index)?;
                Some((paths.get(path)?, auth, R::from_shard(shard)?))
            }
        }
    }
}
