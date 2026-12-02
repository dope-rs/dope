use std::net;

use crate::{runtime::routing, wire::packet::cid};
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

    pub(crate) fn matches_path(&self, route: impl routing::PeerRoute) -> bool {
        routing::matches_peer(route.shard(), self.route.as_ref_id())
    }

    pub(crate) fn into_parts(self) -> (Token, clients::Authority) {
        (self.token, self.auth)
    }
}
