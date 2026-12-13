use std::net;

use crate::{
    runtime::{mux::auth::Boundary, routing},
    wire::packet::cid,
};
use tls::clients;

pub mod accept;
pub(crate) mod initial;
pub mod options;
pub mod status;
pub mod tls;

mod token;
pub(crate) use token::Token;

/// Address-validation state bound to an authentication policy and peer route.
#[must_use = "a saved address token belongs to its matching client endpoint"]
pub struct Reconnect {
    token: Token,
    auth: clients::Authority,
    peer: net::SocketAddr,
    route: cid::Id,
}

impl Reconnect {
    pub(crate) fn new(
        token: Token,
        auth: clients::Authority,
        peer: net::SocketAddr,
        route: cid::Id,
    ) -> Self {
        Self {
            token,
            auth,
            peer,
            route,
        }
    }

    pub const fn peer(&self) -> net::SocketAddr {
        self.peer
    }

    pub const fn auth(&self) -> &clients::Authority {
        &self.auth
    }

    pub(crate) fn matches_path<A: Boundary>(
        &self,
        route: impl routing::PeerRoute,
        keys: A::Peer,
    ) -> bool {
        A::matches::<false>(&keys, route.shard(), &self.route)
    }

    pub(crate) fn into_parts(self) -> (Token, clients::Authority) {
        (self.token, self.auth)
    }
}
