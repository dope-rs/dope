use std::net;

use o3::{alloc, buffer::storage::NonEmpty, mem::rc};

use crate::{
    conn::{
        life,
        wire::path::{self, origin},
    },
    wire::packet::cid,
};

const MAX_ADDRESS_TOKEN_BYTES: usize = 4096;

pub struct State {
    early_data_accepted: bool,
    address_token: Option<(life::Token, net::SocketAddr)>,
}

impl State {
    pub(super) fn new() -> Self {
        Self {
            early_data_accepted: false,
            address_token: None,
        }
    }

    pub(super) fn accept_early(&mut self) {
        self.early_data_accepted = true;
    }

    pub fn is_early(&self) -> bool {
        self.early_data_accepted
    }

    pub(in crate::conn) fn try_store(
        &mut self,
        token: &NonEmpty<&[u8]>,
        path: &path::State,
    ) -> Result<(), alloc::Exhausted> {
        if token.len().get() <= MAX_ADDRESS_TOKEN_BYTES
            && path.origin.authority().is_some()
            && let Some(peer) = path.ingress().peer()
        {
            life::Token::try_store(&mut self.address_token, token, peer.addr())?;
        }
        Ok(())
    }

    pub(in crate::conn) fn try_saved(
        &mut self,
        route: cid::Id,
        origin: &origin::State,
    ) -> Result<Option<life::Reconnect>, rc::Error> {
        let (Some(auth), Some(_)) = (origin.authority(), &self.address_token) else {
            return Ok(None);
        };
        let auth = auth.try_clone()?;
        Ok(self
            .address_token
            .take()
            .map(|(token, peer)| life::Reconnect::new(token, auth, peer, route)))
    }

    /// Moves the final authority edge while its connection is being retired.
    pub(in crate::conn) fn take_final(
        &mut self,
        route: cid::Id,
        origin: &mut origin::State,
    ) -> Option<life::Reconnect> {
        let (token, peer) = self.address_token.take()?;
        Some(life::Reconnect::new(
            token,
            origin.take_auth()?,
            peer,
            route,
        ))
    }
}
