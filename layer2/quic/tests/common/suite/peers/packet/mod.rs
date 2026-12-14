use crate::common::{
    peer::{self, udp},
    runtime::{self, relay},
};
use dope_test::harness::peer::udp::Socket;
pub mod bytes;
pub(crate) mod flight;
pub mod frames;
mod session;
use dope_quic::conn;
use dope_quic::{
    conn::Epoch,
    proto::param,
    security::{
        crypto::{self, Key, error, op},
        qkdf::origin,
    },
    wire::{
        frame::decode::error::Fault,
        packet::{cid, decode, kind, long, short},
        varint,
    },
};
use o3::{alloc, buffer::write::consume};
use peer::sealer;
use rustls::{
    ServerConfig, Side,
    quic::{self, Connection, KeyChange, Secrets},
};
use sealer::Raw;
pub use session::Session;
use std::{net::SocketAddr, sync::Arc};

pub const CID: [u8; 8] = [0x59; 8];

pub(crate) fn initial_key(
    dcid: &[u8],
    side: Side,
) -> Result<Key<kind::Initial, origin::Peer, op::Open>, Error> {
    let keys = sealer::INITIAL
        .map_err(Error::Key)?
        .keys(dcid, side, quic::Version::V1);
    Key::try_new(keys.remote).map_err(Error::Crypto)
}

pub(crate) fn initial(
    mut wire: &mut [u8],
) -> Result<long::Protected<kind::Initial, &mut [u8]>, Error> {
    let packet = long::Sequence::first(&mut wire).map_err(Error::Header)?;
    assert!(wire.is_empty());
    match packet {
        long::Parsed::Initial(packet) => Ok(packet),
        long::Parsed::Handshake(_) => Err(Error::Epoch(Epoch::Handshake)),
        long::Parsed::ZeroRtt(_) => Err(Error::Epoch(Epoch::Application)),
    }
}

pub(crate) fn server_initial<'a>(
    wire: &'a mut [u8],
    key: &Key<kind::Initial, origin::Peer, op::Open>,
) -> Result<long::Decrypted<kind::Initial, &'a mut [u8]>, Error> {
    initial(wire)?.decrypt(key, 0).map_err(Error::Crypto)
}

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Tls(dope_tls::Error),
    Send(relay::SendError),
    Id(consume::Error),
    Header(decode::Error),
    Short(short::Reject),
    Crypto(error::Error),
    Connection(conn::Error),
    VarInt(varint::Error),
    Frame(Fault),
    Wire(peer::Wire),
    Key(sealer::NewError),
    Seal(sealer::SealError),
    Epoch(Epoch),
    Empty(Epoch),
    NotDone,
    Oid { length: usize, matches: usize },
    Offset { expected: u64, actual: u64 },
    Number(u64),
}

pub(crate) fn accept<'wire>(
    config: &Arc<ServerConfig>,
    params: &param::Set,
    local: cid::Id,
    reset: Option<&[u8; 16]>,
    packet: long::Admission<&'wire mut [u8]>,
    socket: &Socket<'_>,
    remote: SocketAddr,
) -> Result<(Session, Option<&'wire mut [u8]>), Error> {
    let original = packet.dcid().into_owned();
    let mut encoded = Vec::new();
    params
        .bind_server(&local, &original, None, reset)
        .encode(&mut encoded)
        .map_err(Error::Allocation)?;
    let mut peer = Session::try_server(Arc::clone(config), local, original, encoded)?;
    let tail = peer.read_initial(packet, socket, remote, None)?;
    Ok((peer, tail))
}

pub(crate) fn recv_open<'wire>(
    peer: &mut Session,
    socket: &Socket<'_>,
    remote: SocketAddr,
    buffer: &'wire mut [u8],
) -> Result<Option<crypto::Opened<&'wire mut [u8]>>, runtime::Error> {
    let Some(wire) = udp::recv(socket, remote, buffer).map_err(runtime::Error::Socket)? else {
        return Ok(None);
    };
    receive_open(peer, wire, socket, remote).map_err(runtime::Error::Peer)
}

pub(crate) fn receive_open<'wire>(
    peer: &mut Session,
    wire: &'wire mut [u8],
    socket: &Socket<'_>,
    remote: SocketAddr,
) -> Result<Option<crypto::Opened<&'wire mut [u8]>>, Error> {
    let Some(packet) = peer.receive(wire, socket, remote, None)? else {
        return Ok(None);
    };
    Ok(Some(peer.open(packet)?))
}

#[derive(Default)]
pub(crate) struct Wire {
    pub output: [Vec<u8>; 3],
    pub read: Option<Key<kind::Handshake, origin::Peer, op::Open>>,
    pub write: Option<Raw>,
    pub early: Option<Raw>,
    pub application: Option<(Key<kind::OneRtt, origin::Peer, op::Open>, Raw)>,
    pub next: Option<Secrets>,
    epoch: usize,
    pub phase: bool,
}

impl Wire {
    /// Advances native keys or restores a retained generation for adversarial packets.
    pub(crate) fn update(
        &mut self,
        previous: Option<Box<dyn quic::PacketKey>>,
    ) -> Result<Box<dyn quic::PacketKey>, Error> {
        let (_, write) = self
            .application
            .as_mut()
            .ok_or(Error::Epoch(Epoch::Application))?;
        let key = match previous {
            Some(key) => key,
            None => {
                self.next
                    .as_mut()
                    .ok_or(Error::Epoch(Epoch::Application))?
                    .next_packet_keys()
                    .local
            }
        };
        self.phase = !self.phase;
        Ok(write.replace(key))
    }

    fn write(&mut self, tls: &mut Connection, next: u64) -> Result<(), Error> {
        loop {
            match tls.write_hs(&mut self.output[self.epoch]) {
                Some(KeyChange::Handshake { keys }) => {
                    self.read = Some(Key::try_new(keys.remote).map_err(Error::Crypto)?);
                    self.write = Some(Raw::from_keys(keys.local, 0).map_err(Error::Key)?);
                    self.epoch = 1;
                }
                Some(KeyChange::OneRtt {
                    keys,
                    next: secrets,
                }) => {
                    self.early = None;
                    self.application = Some((
                        Key::try_new(keys.remote).map_err(Error::Crypto)?,
                        Raw::from_keys(keys.local, next).map_err(Error::Key)?,
                    ));
                    self.next = Some(secrets);
                    self.epoch = 2;
                }
                None => return Ok(()),
            }
        }
    }
}
