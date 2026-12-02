use crate::common::{
    peer::{
        self, Initial,
        sealer::{self, Raw},
    },
    runtime::relay,
    suite::peers::packet::{Error, Session, bytes, wire::Wire},
};
use dope_quic::security::crypto::Key;
use dope_quic::wire::{frame, packet::cid, varint::VarInt};
use dope_test::harness::peer::udp::Socket;
use dope_tls::config;
use o3::alloc;
use o3::buffer::write::Sink as _;
use rustls::{
    ClientConfig, ServerConfig, Side,
    client::{ClientSessionMemoryCache, Resumption},
    quic,
    server::ServerSessionMemoryCache,
};
use std::{mem, net::SocketAddr, sync::Arc};

pub fn empty(out: &mut Vec<u8>, id: VarInt) -> Result<(), alloc::Error> {
    out.write_slices([id.pack().as_ref(), &[0]])
}

pub fn is_reserved(id: u64) -> bool {
    id >= 27 && (id - 27).is_multiple_of(31)
}

pub fn push(out: &mut Vec<u8>, id: VarInt, value: &[u8]) -> Result<(), Error> {
    let length = VarInt::try_from(value.len() as u64).map_err(Error::VarInt)?;
    out.write_slices([id.pack().as_ref(), length.pack().as_ref(), value])
        .map_err(Error::Allocation)
}

pub fn preferred(cid_len: u8) -> [u8; 62] {
    let mut value = [0; 62];
    value[..4].copy_from_slice(&[127, 0, 0, 1]);
    value[4..6].copy_from_slice(&443u16.to_be_bytes());
    value[24] = cid_len;
    value[25..].fill(0x59);
    value
}

pub fn configs<const ID: u8, const CAPACITY: usize>()
-> Result<(ClientConfig, ServerConfig, Arc<ClientSessionMemoryCache>), Error> {
    let (identity, key) = peer::raw(ID).map_err(Error::Tls)?;
    let mut client = config::raw::Identity::client(key).map_err(Error::Tls)?;
    let cache = Arc::new(ClientSessionMemoryCache::new(16));
    client.enable_early_data = true;
    client.resumption = Resumption::store(cache.clone());
    let mut server = identity.server().map_err(Error::Tls)?;
    server.send_tls13_tickets = 2;
    server.max_early_data_size = u32::MAX;
    server.session_storage = ServerSessionMemoryCache::new(CAPACITY);
    Ok((client, server, cache))
}

impl Session {
    pub fn try_server(
        config: Arc<ServerConfig>,
        local: cid::Id,
        original: cid::Id,
        encoded: Vec<u8>,
    ) -> Result<Self, Error> {
        let tls = quic::ServerConnection::new(config, quic::Version::V1, encoded)
            .map_err(dope_tls::Error::Tls)
            .map_err(Error::Tls)?;
        let keys = sealer::INITIAL.map_err(Error::Key)?.keys(
            original.as_slice(),
            Side::Server,
            quic::Version::V1,
        );
        Ok(Self {
            tls: tls.into(),
            wire: Wire::default(),
            initial: (
                Key::try_new(keys.remote).map_err(Error::Crypto)?,
                Raw::from_keys(keys.local, 0).map_err(Error::Key)?,
            ),
            local,
            target: original,
            offsets: [0; 3],
            numbers: [0; 3],
            received: [0; 3],
            phase: false,
        })
    }

    pub fn send(&mut self, socket: &Socket<'_>, remote: SocketAddr) -> Result<(), Error> {
        let initial = mem::take(&mut self.wire.output[0]);
        if !initial.is_empty() {
            let frame = bytes::crypto(VarInt::ZERO, &initial)?;
            let number = self.numbers[0];
            let packet = Initial::new(self.target.as_slice(), self.local.as_slice(), number)
                .seal_with(&frame, &mut self.initial.1)
                .map_err(Error::Wire)?;
            self.numbers[0] += 1;
            relay::send(socket, remote, None, &packet).map_err(Error::Send)?;
        }
        let flight = mem::take(&mut self.wire.output[1]);
        if !flight.is_empty() {
            let packet = self.handshake(&flight)?;
            relay::send(socket, remote, None, &packet).map_err(Error::Send)?;
        }
        let tickets = mem::take(&mut self.wire.output[2]);
        if !tickets.is_empty() {
            let mut frames = bytes::crypto(VarInt::ZERO, &tickets)?;
            frames
                .write_slice(&[frame::TYPE_HANDSHAKE_DONE])
                .map_err(Error::Allocation)?;
            let packet = self.packet(&frames)?;
            relay::send(socket, remote, None, &packet).map_err(Error::Send)?;
        }
        Ok(())
    }
}
