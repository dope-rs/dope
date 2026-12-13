use crate::common::{
    peer::{self, udp},
    runtime::{self, relay},
};
use dope_test::harness::peer::udp::Socket;
pub mod bytes;
pub(crate) mod flight;
pub mod frames;
use dope_quic::{conn, security::relay::Ticket, wire::frame::decode::Cursor};
use dope_quic::{
    conn::Epoch,
    proto::param,
    security::{
        crypto::{self, Key, error, op},
        qkdf::origin,
    },
    wire::{
        frame::{self, decode::error::Fault},
        packet::{cid, decode, kind, long, short},
        varint::{self, VarInt},
    },
};
use o3::{alloc, buffer::write::consume};
use o3::{buffer::write::Sink as _, mem::Rejected};
use peer::{Initial, sealer};
use rustls::{
    ClientConfig, ServerConfig, Side,
    pki_types::ServerName,
    quic::{self, Connection, KeyChange, Secrets},
};
use sealer::Raw;
use std::{
    mem,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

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

pub struct Session {
    pub(crate) tls: quic::Connection,
    pub(crate) wire: Wire,
    initial: (Key<kind::Initial, origin::Peer, op::Open>, Raw),
    pub(crate) local: cid::Id,
    pub(crate) target: cid::Id,
    offsets: [u64; 3],
    pub(crate) numbers: [u64; 3],
    received: [u64; 3],
}

impl Session {
    pub fn try_new(
        config: impl Into<Arc<ClientConfig>>,
        params: &param::Set,
    ) -> Result<Self, Error> {
        let local = cid::Id::try_from(CID).map_err(Error::Id)?;
        let mut encoded = Vec::new();
        params
            .bind_client(&local)
            .encode(&mut encoded)
            .map_err(Error::Allocation)?;
        Self::try_parts(config.into(), local, local, encoded)
    }

    pub(crate) fn try_parts(
        config: Arc<ClientConfig>,
        local: cid::Id,
        original: cid::Id,
        encoded: Vec<u8>,
    ) -> Result<Self, Error> {
        let tls = quic::ClientConnection::new(
            config,
            quic::Version::V1,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
            encoded,
        )
        .map_err(dope_tls::Error::Tls)
        .map_err(Error::Tls)?;
        let wire = Wire {
            early: tls
                .zero_rtt_keys()
                .map(|keys| Raw::from_keys(keys, 0))
                .transpose()
                .map_err(Error::Key)?,
            ..Wire::default()
        };
        let keys = sealer::INITIAL.map_err(Error::Key)?.keys(
            original.as_slice(),
            Side::Client,
            quic::Version::V1,
        );
        let mut peer = Self {
            tls: tls.into(),
            wire,
            initial: (
                Key::try_new(keys.remote).map_err(Error::Crypto)?,
                Raw::from_keys(keys.local, 0).map_err(Error::Key)?,
            ),
            local,
            target: original,
            offsets: [0; 3],
            numbers: [0; 3],
            received: [0; 3],
        };
        peer.wire.write(&mut peer.tls, peer.numbers[2])?;
        Ok(peer)
    }

    pub fn initial(&mut self) -> Result<Vec<u8>, Error> {
        let bytes = mem::take(&mut self.wire.output[0]);
        if bytes.is_empty() {
            return Err(Error::Empty(Epoch::Initial));
        }
        let frame = bytes::crypto(VarInt::ZERO, &bytes)?;
        let packet = Initial::new(
            self.target.as_slice(),
            self.local.as_slice(),
            self.numbers[0],
        )
        .seal_with(&frame, &mut self.initial.1)
        .map_err(Error::Wire)?;
        self.numbers[0] += 1;
        Ok(packet)
    }

    pub fn read_initial<'wire>(
        &mut self,
        packet: long::Admission<&'wire mut [u8]>,
        socket: &Socket<'_>,
        remote: SocketAddr,
        ticket: Option<Ticket>,
    ) -> Result<Option<&'wire mut [u8]>, Error> {
        self.target = packet.scid().into_owned();
        let (packet, failure) = packet.decrypt(&self.initial.0).map_err(Error::Connection)?;
        if let Some(error) = failure {
            return Err(Error::Crypto(error));
        }
        let mut packet = packet.into_inner();
        if let Some(initial) = packet.initial() {
            let (number, body) = initial.map_err(Error::Header)?.into_bound();
            self.received[0] = self.received[0].max(number.get() + 1);
            self.read_frames::<true>(number.get(), body.as_slice(), socket, remote, ticket)?;
        }
        self.receive(packet.into_inner(), socket, remote, ticket)
    }

    pub fn receive<'wire>(
        &mut self,
        mut wire: &'wire mut [u8],
        socket: &Socket<'_>,
        remote: SocketAddr,
        ticket: Option<Ticket>,
    ) -> Result<Option<&'wire mut [u8]>, Error> {
        while !wire.is_empty() {
            let first = wire[0];
            if first & 0x80 == 0 {
                return Ok(Some(wire));
            }
            let packet = long::Sequence::first(&mut wire).map_err(Error::Header)?;
            let source = packet.scid_ref().into_owned();
            self.receive_long(packet, first, source, socket, remote, ticket)?;
        }
        Ok(None)
    }

    pub(crate) fn receive_long(
        &mut self,
        packet: long::Parsed<&mut [u8]>,
        first: u8,
        source: cid::Id,
        socket: &Socket<'_>,
        remote: SocketAddr,
        ticket: Option<Ticket>,
    ) -> Result<(), Error> {
        self.target = source;
        match packet {
            long::Parsed::Initial(packet) => {
                let (number, body) = packet
                    .decrypt(&self.initial.0, self.received[0])
                    .map_err(Error::Crypto)?
                    .into_bound();
                self.received[0] = self.received[0].max(number.get() + 1);
                self.read_frames::<true>(number.get(), body.as_slice(), socket, remote, ticket)?;
            }
            long::Parsed::Handshake(packet) => {
                let key = self
                    .wire
                    .read
                    .as_ref()
                    .ok_or(Error::Epoch(Epoch::Handshake))?;
                let (number, body) = packet
                    .decrypt(key, self.received[1])
                    .map_err(Error::Crypto)?
                    .into_bound();
                self.received[1] = self.received[1].max(number.get() + 1);
                self.read_frames::<false>(number.get(), body.as_slice(), socket, remote, ticket)?;
            }
            long::Parsed::ZeroRtt(_) => return Err(Error::Header(decode::Error::Type { first })),
        }
        Ok(())
    }

    fn read_frames<const INITIAL: bool>(
        &mut self,
        number: u64,
        data: &[u8],
        socket: &Socket<'_>,
        remote: SocketAddr,
        ticket: Option<Ticket>,
    ) -> Result<(), Error> {
        let epoch = if INITIAL {
            Epoch::Initial
        } else {
            Epoch::Handshake
        };
        let mut elicits = false;
        let mut rest = data;
        while let Some((&tag, tail)) = rest.split_first() {
            let mut cursor = Cursor::new(tail);
            match tag {
                frame::TYPE_PADDING => {}
                frame::TYPE_PING => elicits = true,
                frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                    let largest = cursor.varint().map_err(Error::Frame)?;
                    cursor.skip().map_err(Error::Frame)?;
                    let count = cursor.varint().map_err(Error::Frame)?;
                    let first = cursor.varint().map_err(Error::Frame)?;
                    cursor.ranges(count, largest, first).map_err(Error::Frame)?;
                    if tag == frame::TYPE_ACK_ECN {
                        for _ in 0..3 {
                            cursor.skip().map_err(Error::Frame)?;
                        }
                    }
                }
                frame::TYPE_CRYPTO => {
                    elicits = true;
                    self.read_crypto(epoch, &mut cursor)?;
                }
                frame::TYPE_CONNECTION_CLOSE => {
                    cursor.skip().map_err(Error::Frame)?;
                    cursor.skip().map_err(Error::Frame)?;
                    let len = cursor.varint().map_err(Error::Frame)?;
                    cursor.data(len).map_err(Error::Frame)?;
                }
                value => return Err(Error::Frame(Fault::BadType { value })),
            }
            rest = cursor.rest();
        }
        if elicits {
            let largest = VarInt::try_from(number).map_err(Error::VarInt)?;
            let packed = largest.pack();
            let width = packed.as_ref().len();
            let mut ack = [0; 12];
            ack[0] = frame::TYPE_ACK;
            ack[1..1 + width].copy_from_slice(packed.as_ref());
            let ack = &ack[..width + 4];
            let reply = if INITIAL {
                let packet = Initial::new(
                    self.target.as_slice(),
                    self.local.as_slice(),
                    self.numbers[0],
                )
                .seal_with(ack, &mut self.initial.1)
                .map_err(Error::Wire)?;
                self.numbers[0] += 1;
                packet
            } else {
                self.long::<false>(ack)?
            };
            relay::send(socket, remote, ticket, &reply).map_err(Error::Send)?;
        }
        Ok(())
    }

    pub fn read_early(
        &mut self,
        mut wire: &mut [u8],
        key: &Key<kind::ZeroRtt, origin::Peer, op::Open>,
        expected: &[u8],
        taken: &mut usize,
    ) -> Result<u64, Error> {
        let packet = match long::Sequence::first(&mut wire).map_err(Error::Header)? {
            long::Parsed::ZeroRtt(packet) => packet,
            long::Parsed::Initial(_) => return Err(Error::Epoch(Epoch::Initial)),
            long::Parsed::Handshake(_) => return Err(Error::Epoch(Epoch::Handshake)),
        };
        assert!(wire.is_empty());
        let (number, body) = packet
            .decrypt(key, self.received[2])
            .map_err(Error::Crypto)?
            .into_bound();
        let number = number.get();
        self.received[2] = self.received[2].max(number + 1);
        let mut rest = body.as_slice();
        while let Some((&tag, tail)) = rest.split_first() {
            let mut cursor = Cursor::new(tail);
            match tag {
                frame::TYPE_PADDING => {}
                0x08..=0x0f => {
                    assert_eq!(cursor.varint().map_err(Error::Frame)?.get(), 0);
                    let offset = if tag & 4 == 0 {
                        0
                    } else {
                        cursor.varint().map_err(Error::Frame)?.get()
                    };
                    assert_eq!(offset, *taken as u64);
                    assert_eq!(tag & 1, 0);
                    let bytes = if tag & 2 == 0 {
                        let len = cursor.rest().len();
                        cursor.bytes(len, len).map_err(Error::Frame)?
                    } else {
                        let len = cursor.varint().map_err(Error::Frame)?;
                        cursor.data(len).map_err(Error::Frame)?
                    };
                    let end = *taken + bytes.len();
                    assert_eq!(expected.get(*taken..end), Some(bytes));
                    *taken = end;
                }
                value => return Err(Error::Frame(Fault::BadType { value })),
            }
            rest = cursor.rest();
        }
        Ok(number)
    }

    pub fn read_crypto(&mut self, epoch: Epoch, cursor: &mut Cursor<'_>) -> Result<(), Error> {
        let offset = cursor.varint().map_err(Error::Frame)?;
        let len = cursor.varint().map_err(Error::Frame)?;
        let bytes = cursor.data(len).map_err(Error::Frame)?;
        self.crypto_data(epoch, offset.get(), bytes)
    }

    pub fn crypto_data(&mut self, epoch: Epoch, offset: u64, data: &[u8]) -> Result<(), Error> {
        let length = data.len() as u64;
        if offset
            .checked_add(length)
            .is_none_or(|end| end > VarInt::MAX)
        {
            return Err(Error::Frame(Fault::InvalidLength { offset, length }));
        }
        let consumed = match epoch {
            Epoch::Initial => &mut self.offsets[0],
            Epoch::Handshake => &mut self.offsets[1],
            Epoch::Application => &mut self.offsets[2],
        };
        let expected = *consumed;
        if offset > expected {
            return Err(Error::Offset {
                expected,
                actual: offset,
            });
        }
        let skipped = expected - offset;
        if skipped == 0 || skipped < length {
            let bytes = &data[skipped as usize..];
            *consumed += bytes.len() as u64;
            self.tls
                .read_hs_in_space(bytes, epoch.into())
                .map_err(dope_tls::Error::Tls)
                .map_err(Error::Tls)?;
            self.wire.write(&mut self.tls, self.numbers[2])?;
        }
        Ok(())
    }

    pub fn finish(&mut self, corrupt: Option<&[u8]>) -> Result<Vec<u8>, Error> {
        if self.tls.is_handshaking() {
            return Err(Error::NotDone);
        }
        let mut bytes = mem::take(&mut self.wire.output[1]);
        if bytes.is_empty() {
            return Err(Error::Empty(Epoch::Handshake));
        }
        if let Some(oid) = corrupt {
            if oid.is_empty() {
                return Err(Error::Oid {
                    length: 0,
                    matches: 0,
                });
            }
            let (matches, position) = bytes
                .windows(oid.len())
                .enumerate()
                .filter(|(_, bytes)| *bytes == oid)
                .fold((0, 0), |(count, _), (offset, _)| (count + 1, offset));
            if matches != 1 {
                return Err(Error::Oid {
                    length: oid.len(),
                    matches,
                });
            }
            bytes[position + oid.len() - 1] = 0x7f;
        }
        self.long::<false>(&bytes::crypto(VarInt::ZERO, &bytes)?)
    }

    pub fn long<const EARLY: bool>(&mut self, frames: &[u8]) -> Result<Vec<u8>, Error> {
        let (first, index, epoch) = if EARLY {
            (0xd3, 2, Epoch::Application)
        } else {
            (0xe3, 1, Epoch::Handshake)
        };
        let number = self.numbers[index];
        let encoded = u32::try_from(number).map_err(|_| Error::Number(number))?;
        let mut header = vec![first, 0, 0, 0, 1];
        header.push(self.target.as_slice().len() as u8);
        header.extend(self.target.as_slice());
        header.push(self.local.as_slice().len() as u8);
        header.extend(self.local.as_slice());
        let length = (4 + frames.len() + 16) as u64;
        header
            .write_slice(
                VarInt::new(length)
                    .ok_or(Error::VarInt(varint::Error::TooLarge { value: length }))?
                    .pack()
                    .as_ref(),
            )
            .map_err(Error::Allocation)?;
        header.extend(encoded.to_be_bytes());
        let key = if EARLY {
            &mut self.wire.early
        } else {
            &mut self.wire.write
        };
        let packet = key
            .as_mut()
            .ok_or(Error::Epoch(epoch))?
            .seal(&header, frames, number, header.len() - 4, 4)
            .map_err(Error::Seal)?;
        self.numbers[index] = number + 1;
        Ok(packet)
    }

    pub fn open<'wire>(
        &mut self,
        packet: &'wire mut [u8],
    ) -> Result<crypto::Opened<&'wire mut [u8]>, Error> {
        let (read, _) = self
            .wire
            .application
            .as_ref()
            .ok_or(Error::Epoch(Epoch::Application))?;
        let packet = short::Protected::parse(packet, self.local.as_ref_id().length())
            .map_err(Rejected::discard)
            .map_err(Error::Short)?;
        let packet = read
            .unmask(packet, self.received[2])
            .and_then(crypto::Unmasked::open)
            .map_err(Rejected::discard)
            .map_err(Error::Crypto)?;
        self.received[2] = self.received[2].max(packet.number().get() + 1);
        Ok(packet)
    }

    pub fn packet(&mut self, frames: &[u8]) -> Result<Vec<u8>, Error> {
        let mut header = vec![0x43 | (u8::from(self.wire.phase) << 2)];
        header.extend(self.target.as_slice());
        let offset = header.len();
        let number = self.numbers[2];
        let encoded = u32::try_from(number).map_err(|_| Error::Number(number))?;
        header.extend(encoded.to_be_bytes());
        let (_, seal) = self
            .wire
            .application
            .as_mut()
            .ok_or(Error::Epoch(Epoch::Application))?;
        let packet = seal
            .seal(&header, frames, number, offset, 4)
            .map_err(Error::Seal)?;
        self.numbers[2] = number + 1;
        Ok(packet)
    }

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
            let packet = self.long::<false>(&bytes::crypto(VarInt::ZERO, &flight)?)?;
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
