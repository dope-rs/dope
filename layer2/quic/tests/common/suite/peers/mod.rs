use crate::common::peer;
pub mod bounds;
pub mod config;
pub mod life;
pub mod mutual;
pub mod packet;
pub mod path;
pub mod receive;
pub mod tls;
use dope_quic::conn::life::options::Options;
use dope_quic::conn::life::tls::clients;
use o3::buffer::storage;
use std::net::Ipv4Addr;
use std::time::Instant;

use dope_quic::conn;
use dope_quic::conn::life::accept;
use dope_quic::proto::{early::ReplayCap, param};
use dope_quic::runtime::routing::{self, PeerRoute, Plain};
use dope_quic::wire::packet::cid;
use peer::{Pair, Setup};
use rustls::{client::Resumption, pki_types::ServerName};

pub const CID: [u8; 8] = [0xE0, 0xE1, 0xE2, 0xE3, 0xE4, 0xE5, 0xE6, 0xE7];

pub struct Authority {
    pub server: accept::Authority,
    pub client: clients::Authority,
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
        use dope_tls::config;

        let (signing, key) = peer::raw(0x77).map_err(Setup::Identity)?;
        let mut config = config::raw::Identity::client(key).map_err(Setup::Tls)?;
        config.resumption = Resumption::in_memory_sessions(16);
        config.enable_early_data = true;
        let name = ServerName::IpAddress(Ipv4Addr::LOCALHOST.into());
        let client = clients::Authority::try_new(config, name)
            .map_err(|cause| Setup::Authority(cause.into()))?;
        let mut config = signing.server().map_err(Setup::Tls)?;
        config.send_tls13_tickets = 2;
        let server = accept::Authority::with_early(config, options, ReplayCap::fixed::<64>())
            .map_err(Setup::Authority)?;
        Ok(Self { server, client })
    }

    pub fn first<R: PeerRoute>(
        &self,
        route: R,
        entropy: [u8; routing::ENTROPY_LEN],
    ) -> Result<(), Setup> {
        let local = route.issue(entropy);
        let peer = Plain.issue(CID);
        let initial = if R::CONNECTION_ID_LEN == routing::ENTROPY_LEN {
            peer
        } else {
            local
        };
        match self.pair_to(&self.server, initial, local, peer, route) {
            Ok(ref mut pair) => {
                pair.exchange(Instant::now(), 4)?;
                pair.try_ready()
            }
            Err(error) => Err(error),
        }
    }

    pub fn resume(
        &self,
        initial: cid::Id,
        local: cid::Id,
        route: impl PeerRoute,
    ) -> Result<conn::Connection, Setup> {
        self.client
            .connect::<0, Vec<u8>, storage::Shared>(initial, local, Self::options()?, route)
            .map_err(Setup::Connect)
    }

    pub fn resumed(
        &self,
        target: &accept::Authority,
        server: [u8; routing::ENTROPY_LEN],
        client: [u8; routing::ENTROPY_LEN],
    ) -> Result<Pair, Setup> {
        self.pair_to(
            target,
            Plain.issue([0x61; routing::ENTROPY_LEN]),
            Plain.issue(server),
            Plain.issue(client),
            Plain,
        )
    }

    fn pair_to(
        &self,
        target: &accept::Authority,
        initial: cid::Id,
        local: cid::Id,
        peer: cid::Id,
        route: impl PeerRoute,
    ) -> Result<Pair, Setup> {
        let server = target
            .accept::<storage::Shared>(accept::Ids::initial(initial, local, peer))
            .map_err(Setup::Accept)?;
        let client = self.resume(initial, peer, route)?;
        Ok(Pair {
            server,
            client,
            work: conn::Workspace::try_new().map_err(Setup::Workspace)?,
        })
    }
}
