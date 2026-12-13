use crate::common::peer;
pub mod bounds;
pub(crate) mod cid;
pub mod config;
pub mod packet;
pub mod path;
pub mod tls;

use dope_quic::conn::life::{accept, options::Options};
use dope_quic::proto::{early, param};
use o3::depot::capacity;
use peer::Setup;
use rustls::{ClientConfig, client::Resumption};
use std::sync::Arc;

pub const CID: [u8; 8] = [0xE0, 0xE1, 0xE2, 0xE3, 0xE4, 0xE5, 0xE6, 0xE7];

pub struct Authority {
    pub server: accept::Authority,
    pub client: Arc<ClientConfig>,
}

impl Authority {
    pub fn params() -> Result<param::Set, param::Error> {
        param::Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .initial_data(1 << 20)
            .local_bidi(1 << 20)
            .remote_bidi(1 << 20)
            .stream_uni(1 << 20)
            .bidi_count(8)
            .try_build()
    }

    pub fn options() -> Result<Options, Setup> {
        Options::try_from(Self::params().map_err(Setup::Params)?).map_err(Setup::Options)
    }

    pub fn try_default() -> Result<Self, Setup> {
        Self::try_new(Self::options()?)
    }

    pub fn try_new(options: Options) -> Result<Self, Setup> {
        use dope_tls::config::keys;

        let (signing, key) = peer::raw(0x77).map_err(Setup::Identity)?;
        let mut client = keys::Identity::client(key).map_err(Setup::Tls)?;
        client.resumption = Resumption::in_memory_sessions(16);
        client.enable_early_data = true;
        let mut config = signing.server().map_err(Setup::Tls)?;
        config.send_tls13_tickets = 2;
        let server = accept::Authority::from_parts(
            config,
            options,
            Some(capacity::Limit::<{ early::CAPACITY }>::fixed::<64>()),
        )
        .map_err(Setup::Authority)?;
        Ok(Self {
            server,
            client: Arc::new(client),
        })
    }
}
