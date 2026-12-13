use std::mem;

use crate::conn::{
    self,
    life::tls::clients,
    output::Derived,
    wire::path::setup::{NewToken, Tokens},
};
use crate::runtime::mux::auth::Boundary;
use crate::security::secrets;
use crate::wire::packet::cid;

pub(in crate::conn) struct State {
    pub(in crate::conn) original_dcid: cid::Id,
    pub(in crate::conn) peer_first_scid: Option<cid::Id>,
    pub(in crate::conn) retry_source_cid: Option<cid::Id>,
    tokens: Tokens,
}

impl State {
    pub(in crate::conn::wire::path) fn new(
        original: cid::Id,
        peer: Option<cid::Id>,
        tokens: Tokens,
    ) -> Self {
        Self {
            original_dcid: original,
            peer_first_scid: peer,
            retry_source_cid: None,
            tokens,
        }
    }

    pub(in crate::conn::wire::path) fn validate_id<A: Boundary, const RETRY: bool>(
        &self,
        id: &cid::Id,
    ) -> Result<(), conn::Error> {
        if let Tokens::Client { auth, shard, .. } = &self.tokens
            && auth
                .as_ref()
                .is_none_or(|auth| !auth.matches_peer::<A, RETRY>(*shard, id))
        {
            return Err(conn::Error::ProtocolViolation);
        }
        Ok(())
    }

    pub(in crate::conn) fn authority(&self) -> Option<&clients::Authority> {
        let Tokens::Client { auth, .. } = &self.tokens else {
            return None;
        };
        auth.as_ref()
    }

    pub(in crate::conn) fn take_auth(&mut self) -> Option<clients::Authority> {
        let Tokens::Client { auth, .. } = &mut self.tokens else {
            return None;
        };
        auth.take()
    }

    pub(in crate::conn) fn initial(&self) -> &[u8] {
        match &self.tokens {
            Tokens::Client { initial, .. } => initial,
            Tokens::Server(_) => &[],
        }
    }

    pub(in crate::conn) fn retry(&mut self, mut wire: Vec<u8>) -> Vec<u8> {
        if let Tokens::Client { initial, .. } = &mut self.tokens {
            mem::swap(initial, &mut wire);
        }
        wire.clear();
        wire
    }

    pub(in crate::conn) fn token(&mut self) -> &mut Option<NewToken> {
        let Tokens::Server(token) = &mut self.tokens else {
            unreachable!("server")
        };
        token
    }

    pub(in crate::conn) const fn issued(&self) -> Option<&[u8; secrets::Address::WIRE_LEN]> {
        match &self.tokens {
            Tokens::Server(Some(NewToken::Issued(token))) => Some(token),
            _ => None,
        }
    }

    pub(in crate::conn) fn migrate(&mut self, derived: &mut Derived) {
        if let Tokens::Server(token) = &mut self.tokens {
            match token {
                Some(image) => *image = NewToken::Queued,
                None => derived.renew_token(),
            }
        }
    }
}

const _: () = assert!(mem::size_of::<Tokens>() == 40);
