use std::sync::Arc;

use dope_tls::tls::client;
use rustls::{ClientConfig, client::Resumption, quic};

use crate::proto::param;
use crate::runtime::mux::auth::Boundary;
use crate::{conn, errors, runtime::routing, security::qkdf, stream, wire::packet::cid};
use conn::{life, wire};
use life::{initial::assembly, options, tls::clients};
use setup::Tokens;
use wire::{path::setup, tls::Handshake};

pub(crate) struct Client<'a> {
    dcid: cid::Id,
    local: cid::Id,
    input: &'a mut options::Options,
}

impl<'a> Client<'a> {
    pub(crate) fn new(dcid: cid::Id, local: cid::Id, opts: &'a mut options::Options) -> Self {
        Self {
            dcid,
            local,
            input: opts,
        }
    }

    pub(crate) fn try_direct<'d, A, const DOMAIN: u8, B, const TRACKED: usize>(
        self,
        auth: clients::Authority,
        route: impl routing::PeerRoute,
        token: Option<life::Token>,
    ) -> Result<conn::Machine<'d, DOMAIN, B, TRACKED>, errors::Connect>
    where
        A: Boundary,
        B: stream::Recv,
    {
        let shard = route.shard();
        let target = auth.target();
        let mut hs = self.try_tls(target, Arc::clone(&target.config))?;
        let mut peer = match hs.early_params() {
            None => None,
            Some(bytes) => {
                let bytes = bytes.map_err(errors::Connect::Protocol)?;
                let peer = match param::Codec::decode(bytes) {
                    Ok(peer) => peer,
                    Err(error) => {
                        return Err(errors::Connect::Protocol(conn::Error::from(error)));
                    }
                };
                if peer
                    .identity()
                    .initial()
                    .is_none_or(|cid| !auth.matches_peer::<A, false>(shard, cid))
                {
                    drop(hs);
                    let mut config = target.config.as_ref().clone();
                    config.resumption = Resumption::disabled();
                    hs = self.try_tls(target, Arc::new(config))?;
                    None
                } else {
                    Some(peer)
                }
            }
        };
        let token = token.map(life::Token::into_wire).unwrap_or_default();
        let reset = self.input.security.stateless_reset_secret.take();
        assembly::Assembly {
            input: self.input,
            wire: hs,
            identities: setup::Identities {
                local_cid: self.local,
                original_dcid: self.dcid,
                peer_cid: self.dcid,
                peer_first_scid: None,
            },
            tokens: Tokens::Client {
                initial: token,
                shard,
                auth: Some(auth),
            },
            valid: true,
        }
        .try_finish(reset, &mut peer)
    }

    fn try_tls<const DOMAIN: u8>(
        &self,
        target: &client::Plan,
        config: Arc<ClientConfig>,
    ) -> Result<Handshake<DOMAIN>, errors::Connect> {
        let mut params = Vec::new();
        self.input
            .transport
            .params()
            .bind_client(&self.local)
            .encode(&mut params)?;
        let alpn = target.try_alpn()?;
        let state = quic::ClientConnection::new_with_alpn(
            config,
            quic::Version::V1,
            target.name.clone(),
            params,
            alpn,
        )
        .map_err(errors::Connect::Setup)?;
        let keys = qkdf::Initial::try_new(&self.dcid)
            .and_then(qkdf::Pair::try_client)
            .map_err(|error| errors::Connect::Protocol(error.into()))?;
        let mut hs = Handshake::try_new(
            state.into(),
            keys.peer,
            keys.local,
            self.input.journals.crypto,
        )
        .map_err(errors::Connect::TlsCrypto)?;
        hs.try_start().map_err(errors::Connect::Protocol)?;
        Ok(hs)
    }
}
