use crate::common::{
    peer,
    suite::{mux::dispatch::Capture, peers::packet::Error},
};
use dope_quic::{
    proto::cid::Rotation,
    runtime::endpoint::{self, config::Config},
    wire::{frame, packet::cid, varint::VarInt},
};
use dope_tls::config::keys;
use o3::buffer::write::Sink as _;
use rustls::{
    ClientConfig, ServerConfig, SupportedCipherSuite,
    client::{ClientSessionMemoryCache, Resumption},
    crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256,
    server::ServerSessionMemoryCache,
    version::TLS13,
};
use std::sync::Arc;

pub const DISPATCH: Config = Config {
    max_conns: 1,
    outgoing_capacity: 16,
    outgoing_bytes_capacity: 64 << 10,
    packet_buffer_slots: 16,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

pub const INSTALL: Config = Config {
    max_conns: 1,
    outgoing_capacity: 8,
    outgoing_bytes_capacity: 16 << 10,
    packet_buffer_slots: 8,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct Dispatch<'d> {
    #[pin]
    #[app(control)]
    pub(crate) server: endpoint::Endpoint<'d, 0, Capture<'d, 0>>,
    #[pin]
    #[app(control)]
    pub(crate) client: endpoint::Endpoint<'d, 1, Capture<'d, 1>>,
}

pub(crate) fn push(out: &mut Vec<u8>, id: VarInt, value: &[u8]) -> Result<(), Error> {
    let length = VarInt::try_from(value.len() as u64).map_err(Error::VarInt)?;
    out.write_slices([id.pack().as_ref(), length.pack().as_ref(), value])
        .map_err(Error::Allocation)
}

pub const PREFERRED: [u8; 62] = [
    127, 0, 0, 1, 1, 187, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 8, 0x59, 0x59,
    0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59,
    0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59, 0x59,
    0x59, 0x59, 0x59,
];

pub(crate) fn configs<const ID: u8, const CAPACITY: usize>()
-> Result<(ClientConfig, ServerConfig, Arc<ClientSessionMemoryCache>), Error> {
    let (identity, key) = peer::raw(ID).map_err(Error::Tls)?;
    let mut client = keys::Identity::client(key).map_err(Error::Tls)?;
    let cache = Arc::new(ClientSessionMemoryCache::new(16));
    client.enable_early_data = true;
    client.resumption = Resumption::store(cache.clone());
    let mut server = identity.server().map_err(Error::Tls)?;
    server.send_tls13_tickets = 2;
    server.max_early_data_size = u32::MAX;
    server.session_storage = ServerSessionMemoryCache::new(CAPACITY);
    Ok((client, server, cache))
}

/// Selects one suite while retaining the fixture's native signing identity.
pub(crate) fn suite(
    config: &mut ServerConfig,
    suite: SupportedCipherSuite,
) -> Result<(), rustls::Error> {
    let mut provider = config.crypto_provider().as_ref().clone();
    provider.cipher_suites = vec![suite];
    if suite.suite() != TLS13_AES_128_GCM_SHA256.suite() {
        provider.cipher_suites.push(TLS13_AES_128_GCM_SHA256);
    }
    let mut next = ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&TLS13])?
        .with_no_client_auth()
        .with_cert_resolver(Arc::clone(&config.cert_resolver));
    next.ignore_client_order = true;
    next.send_tls13_tickets = 0;
    *config = next;
    Ok(())
}

pub(crate) fn notice(sequence: u8, prior: u8) -> Result<Vec<u8>, Error> {
    let id = cid::Id::try_from([0x59, sequence, 0, 0, 0, 0, 0, 0]).map_err(Error::Id)?;
    notice_with_id(sequence, prior, id.as_ref_id())
}

pub(crate) fn notice_with_id(sequence: u8, prior: u8, id: cid::Ref<'_>) -> Result<Vec<u8>, Error> {
    let mut frame = Vec::new();
    frame
        .write_slices([
            &[frame::TYPE_NEW_CONNECTION_ID],
            VarInt::from_u8(sequence).pack().as_ref(),
            VarInt::from_u8(prior).pack().as_ref(),
            &[id.length().get()],
            id.into_slice(),
            &[sequence; 16],
        ])
        .map_err(Error::Allocation)?;
    Ok(frame)
}
