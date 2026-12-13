use std::sync::Arc;

use rustls::{ServerConfig, quic};

use crate::{
    conn, errors,
    security::{qkdf, secrets},
    stream,
};
use conn::{life, wire};
use life::{accept, initial::assembly, options};
use wire::{path::setup, tls};

pub(crate) struct Acceptor<'a> {
    ids: accept::Ids,
    input: &'a options::Options,
}

impl<'a> Acceptor<'a> {
    pub(crate) fn new(ids: accept::Ids, opts: &'a options::Options) -> Self {
        Self { ids, input: opts }
    }

    pub(crate) fn try_owned<'d, const DOMAIN: u8, B, const TRACKED: usize>(
        self,
        config: Arc<ServerConfig>,
        keys: Option<qkdf::Pair>,
    ) -> Result<conn::Machine<'d, DOMAIN, B, TRACKED>, errors::Connect>
    where
        B: stream::Recv,
    {
        let Self { ids, input } = self;
        let reset = input
            .security
            .stateless_reset_secret
            .as_ref()
            .map(|secret| secret.token_for(&ids.local_cid));
        let valid = ids.proof.is_some();
        let original = ids.proof.and_then(secrets::Proof::original);
        let mut params = Vec::new();
        input
            .transport
            .params()
            .bind_server(
                &ids.local_cid,
                original.as_ref().unwrap_or(&ids.initial_dcid),
                original.is_some().then_some(&ids.initial_dcid),
                reset.as_ref(),
            )
            .encode(&mut params)?;
        let state = quic::ServerConnection::new(config, quic::Version::V1, params)
            .map_err(errors::Connect::Setup)?;
        let keys = match keys {
            Some(keys) => keys,
            None => qkdf::Initial::try_new(&ids.initial_dcid)
                .and_then(qkdf::Pair::try_server)
                .map_err(|error| errors::Connect::Protocol(error.into()))?,
        };
        let hs =
            tls::Handshake::try_new(state.into(), keys.peer, keys.local, input.journals.crypto)
                .map_err(errors::Connect::TlsCrypto)?;
        assembly::Assembly {
            input,
            wire: hs,
            identities: setup::Identities {
                local_cid: ids.local_cid,
                original_dcid: ids.initial_dcid,
                peer_cid: ids.peer_cid,
                peer_first_scid: Some(ids.peer_cid),
            },
            tokens: setup::Tokens::Server(None),
            valid,
        }
        .try_finish(input.security.stateless_reset_secret.clone(), &mut None)
    }
}
