use std::net;

use o3::{alloc, buffer::storage::NonEmpty, mem::rc};

use crate::{
    conn::life::{self, tls::clients},
    wire::packet::cid,
};

const MAX_ADDRESS_TOKEN_BYTES: usize = 4096;

pub struct State<A = Option<clients::Authority>> {
    early_data_accepted: bool,
    address_token_authority: A,
    address_token: Option<(life::Token, net::SocketAddr)>,
}

impl<A> State<A> {
    pub(super) fn new(auth: A) -> Self {
        Self {
            early_data_accepted: false,
            address_token_authority: auth,
            address_token: None,
        }
    }

    pub(super) fn accept_early(&mut self) {
        self.early_data_accepted = true;
    }

    pub fn is_early(&self) -> bool {
        self.early_data_accepted
    }
}

impl State<()> {
    pub(super) fn bind_auth(self, auth: clients::Authority) -> State {
        State {
            early_data_accepted: self.early_data_accepted,
            address_token_authority: Some(auth),
            address_token: self.address_token,
        }
    }
}

impl State {
    pub(in crate::conn) fn try_store(
        &mut self,
        token: &NonEmpty<&[u8]>,
        peer: Option<net::SocketAddr>,
    ) -> Result<(), alloc::Exhausted> {
        if let (Some(_), Some(peer)) = (&self.address_token_authority, peer)
            && token.len().get() <= MAX_ADDRESS_TOKEN_BYTES
        {
            life::Token::try_store(&mut self.address_token, token, peer)?;
        }
        Ok(())
    }

    pub(in crate::conn) fn try_saved(
        &mut self,
        route: cid::Id,
    ) -> Result<Option<life::Reconnect>, rc::Error> {
        let (Some(auth), Some(_)) = (&self.address_token_authority, &self.address_token) else {
            return Ok(None);
        };
        let auth = auth.try_clone()?;
        Ok(self
            .address_token
            .take()
            .map(|(token, peer)| life::Reconnect::new(token, auth, peer, route)))
    }
}

impl<A> State<Option<A>> {
    /// Moves the final authority edge while its connection is being retired.
    pub(in crate::conn) fn take_final(&mut self) -> Option<(life::Token, A, net::SocketAddr)> {
        self.address_token_authority.as_ref()?;
        let (token, peer) = self.address_token.take()?;
        Some((token, self.address_token_authority.take()?, peer))
    }
}
