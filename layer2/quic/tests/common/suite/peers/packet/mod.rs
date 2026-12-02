use crate::common::{peer, runtime::relay};
use dope_test::harness::peer::udp::Socket;
pub mod bytes;
pub mod params;
mod wire;

use std::{
    mem,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

use dope_quic::{
    conn::{Epoch, State},
    proto::param,
    security::{
        crypto::{self, Key, op},
        qkdf::origin,
    },
    wire::{
        frame::{self, decode::error},
        packet::{
            cid, decode, kind,
            long::{self, sequence::Sequence as _},
            short,
        },
        varint::{self, VarInt},
    },
};
use o3::{alloc, buffer::write::consume};
use peer::{Initial, sealer};
use rustls::{ClientConfig, Side, pki_types::ServerName, quic};
use sealer::Raw;
use wire::Wire;

pub const CID: [u8; 8] = [0x59; 8];

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Tls(dope_tls::Error),
    Send(relay::SendError),
    Id(consume::Error),
    Header(decode::Error),
    Short(short::Reject),
    Crypto(crypto::Error),
    Connection(dope_quic::conn::Error),
    VarInt(varint::Error),
    Frame(error::Fault),
    Wire(peer::Wire),
    Key(sealer::NewError),
    Seal(sealer::SealError),
    Epoch(Epoch),
    Empty(Epoch),
    NotDone,
    Oid { length: usize, matches: usize },
    Offset { expected: u64, actual: u64 },
    Number(u64),
    State(State),
}

pub struct Session {
    pub(crate) tls: quic::Connection,
    wire: Wire,
    initial: (Key<kind::Initial, origin::Peer, op::Open>, Raw),
    pub(crate) local: cid::Id,
    pub(crate) target: cid::Id,
    offsets: [u64; 3],
    numbers: [u64; 3],
    received: [u64; 3],
    phase: bool,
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

    pub fn try_encoded(
        config: impl Into<Arc<ClientConfig>>,
        encoded: Vec<u8>,
    ) -> Result<Self, Error> {
        let local = cid::Id::try_from(CID).map_err(Error::Id)?;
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
        let mut wire = Wire::default();
        wire.early = tls
            .zero_rtt_keys()
            .map(|keys| Raw::from_keys(keys, 0))
            .transpose()
            .map_err(Error::Key)?;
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
            phase: false,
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

    pub fn receive_initial<'wire>(
        &mut self,
        packet: long::Admission<&'wire mut [u8]>,
        socket: &Socket<'_>,
        remote: SocketAddr,
        ticket: Option<dope_quic::security::relay::Ticket>,
    ) -> Result<Option<&'wire mut [u8]>, Error> {
        self.target = packet.scid().into_owned();
        let (packet, failure) = packet.decrypt(&self.initial.0).map_err(Error::Connection)?;
        if let Some(error) = failure {
            return Err(Error::Crypto(error));
        }
        let mut packet = packet.into_inner();
        if let Some(initial) = packet.initial() {
            let initial = initial.map_err(Error::Header)?;
            let number = initial.number();
            self.received[0] = self.received[0].max(number + 1);
            self.read_frames::<true>(number, initial.body(), socket, remote, ticket)?;
        }
        self.receive(packet.into_inner(), socket, remote, ticket)
    }

    pub fn receive<'wire>(
        &mut self,
        mut wire: &'wire mut [u8],
        socket: &Socket<'_>,
        remote: SocketAddr,
        ticket: Option<dope_quic::security::relay::Ticket>,
    ) -> Result<Option<&'wire mut [u8]>, Error> {
        while !wire.is_empty() {
            let first = wire[0];
            if first & 0x80 == 0 {
                return Ok(Some(wire));
            }
            let packet = (&mut wire).first().map_err(Error::Header)?;
            let source = packet.scid();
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
        ticket: Option<dope_quic::security::relay::Ticket>,
    ) -> Result<(), Error> {
        self.target = source;
        match packet {
            long::Parsed::Initial(packet) => {
                let packet = packet
                    .decrypt(&self.initial.0, self.received[0])
                    .map_err(Error::Crypto)?;
                let number = packet.number();
                self.received[0] = self.received[0].max(number + 1);
                self.read_frames::<true>(number, packet.body(), socket, remote, ticket)?;
            }
            long::Parsed::Handshake(packet) => {
                let key = self
                    .wire
                    .read
                    .as_ref()
                    .ok_or(Error::Epoch(Epoch::Handshake))?;
                let packet = packet
                    .decrypt(key, self.received[1])
                    .map_err(Error::Crypto)?;
                let number = packet.number();
                self.received[1] = self.received[1].max(number + 1);
                self.read_frames::<false>(number, packet.body(), socket, remote, ticket)?;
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
        ticket: Option<dope_quic::security::relay::Ticket>,
    ) -> Result<(), Error> {
        let (epoch, index) = if INITIAL {
            (Epoch::Initial, 0)
        } else {
            (Epoch::Handshake, 1)
        };
        let mut elicits = false;
        let mut rest = data;
        while let Some((&tag, tail)) = rest.split_first() {
            let mut cursor = frame::decode::Cursor::new(tail);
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
                value => return Err(Error::Frame(error::Fault::BadType { value })),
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
            let next = self.numbers[index];
            let reply = if index == 0 {
                Initial::new(self.target.as_slice(), self.local.as_slice(), next)
                    .seal_with(ack, &mut self.initial.1)
                    .map_err(Error::Wire)?
            } else {
                let header = self.long_header(0xe3, ack.len(), next)?;
                self.wire
                    .write
                    .as_mut()
                    .ok_or(Error::Epoch(Epoch::Handshake))?
                    .seal(&header, ack, next, header.len() - 4, 4)
                    .map_err(Error::Seal)?
            };
            self.numbers[index] += 1;
            relay::send(socket, remote, ticket, &reply).map_err(Error::Send)?;
        }
        Ok(())
    }

    pub fn read_early(
        &mut self,
        wire: &mut [u8],
        key: &Key<kind::ZeroRtt, origin::Peer, op::Open>,
        expected: &[u8],
        delivered: &mut usize,
    ) -> Result<(), Error> {
        let packet = match long::Parsed::parse(wire).map_err(Error::Header)? {
            long::Parsed::ZeroRtt(packet) => packet,
            long::Parsed::Initial(_) => return Err(Error::Epoch(Epoch::Initial)),
            long::Parsed::Handshake(_) => return Err(Error::Epoch(Epoch::Handshake)),
        };
        let packet = packet
            .decrypt(key, self.received[2])
            .map_err(Error::Crypto)?;
        self.received[2] = self.received[2].max(packet.number() + 1);
        let mut rest = packet.body();
        while let Some((&tag, tail)) = rest.split_first() {
            let mut cursor = frame::decode::Cursor::new(tail);
            match tag {
                frame::TYPE_PADDING => {}
                0x08..=0x0f => {
                    assert_eq!(cursor.varint().map_err(Error::Frame)?.get(), 0);
                    let offset = if tag & 4 == 0 {
                        0
                    } else {
                        cursor.varint().map_err(Error::Frame)?.get()
                    };
                    assert_eq!(offset, *delivered as u64);
                    assert_eq!(tag & 1, 0);
                    let bytes = if tag & 2 == 0 {
                        let len = cursor.rest().len();
                        cursor.bytes(len, len).map_err(Error::Frame)?
                    } else {
                        let len = cursor.varint().map_err(Error::Frame)?;
                        cursor.data(len).map_err(Error::Frame)?
                    };
                    let end = *delivered + bytes.len();
                    assert_eq!(expected.get(*delivered..end), Some(bytes));
                    *delivered = end;
                }
                value => return Err(Error::Frame(error::Fault::BadType { value })),
            }
            rest = cursor.rest();
        }
        Ok(())
    }

    pub fn read_crypto(
        &mut self,
        epoch: Epoch,
        cursor: &mut frame::decode::Cursor<'_>,
    ) -> Result<(), Error> {
        let offset = cursor.varint().map_err(Error::Frame)?;
        let len = cursor.varint().map_err(Error::Frame)?;
        let bytes = cursor.data(len).map_err(Error::Frame)?;
        error::Fault::check_span(offset, len).map_err(Error::Frame)?;
        let consumed = match epoch {
            Epoch::Initial => &mut self.offsets[0],
            Epoch::Handshake => &mut self.offsets[1],
            Epoch::Application => &mut self.offsets[2],
        };
        let expected = *consumed;
        if offset.get() > expected {
            return Err(Error::Offset {
                expected,
                actual: offset.get(),
            });
        }
        let skipped = expected - offset.get();
        if skipped == 0 || skipped < len.get() {
            let bytes = &bytes[skipped as usize..];
            *consumed += bytes.len() as u64;
            self.tls
                .read_hs(bytes)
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
        self.handshake(&bytes)
    }

    fn long_header(&self, first: u8, len: usize, number: u64) -> Result<Vec<u8>, Error> {
        let number = u32::try_from(number).map_err(|_| Error::Number(number))?;
        let mut header = vec![first, 0, 0, 0, 1];
        header.push(self.target.as_slice().len() as u8);
        header.extend(self.target.as_slice());
        header.push(self.local.as_slice().len() as u8);
        header.extend(self.local.as_slice());
        let length = (4 + len + 16) as u64;
        VarInt::new(length)
            .ok_or(Error::VarInt(varint::Error::TooLarge { value: length }))?
            .encode(&mut header)
            .map_err(Error::Allocation)?;
        header.extend(number.to_be_bytes());
        Ok(header)
    }

    fn handshake(&mut self, bytes: &[u8]) -> Result<Vec<u8>, Error> {
        let frame = bytes::crypto(VarInt::ZERO, bytes)?;
        let number = self.numbers[1];
        let header = self.long_header(0xe3, frame.len(), number)?;
        let packet = self
            .wire
            .write
            .as_mut()
            .ok_or(Error::Epoch(Epoch::Handshake))?
            .seal(&header, &frame, number, header.len() - 4, 4)
            .map_err(Error::Seal)?;
        self.numbers[1] += 1;
        Ok(packet)
    }

    pub fn early(&mut self, frames: &[u8]) -> Result<Vec<u8>, Error> {
        let header = self.long_header(0xd3, frames.len(), self.numbers[2])?;
        let packet = self
            .wire
            .early
            .as_mut()
            .ok_or(Error::Epoch(Epoch::Application))?
            .seal(&header, frames, self.numbers[2], header.len() - 4, 4)
            .map_err(Error::Seal)?;
        self.numbers[2] += 1;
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
        let packet = short::Protected::parse(packet, self.local.length())
            .map_err(o3::mem::Rejected::discard)
            .map_err(Error::Short)?;
        let packet = read
            .decrypt(packet, self.received[2])
            .map_err(o3::mem::Rejected::discard)
            .map_err(Error::Crypto)?;
        self.received[2] = self.received[2].max(packet.number().get() + 1);
        Ok(packet)
    }

    pub fn set_target(&mut self, target: cid::Id) {
        self.target = target;
    }

    /// Advances native keys or restores a retained generation for adversarial packets.
    pub fn update_key(
        &mut self,
        previous: Option<Box<dyn quic::PacketKey>>,
    ) -> Result<Box<dyn quic::PacketKey>, Error> {
        let (_, write) = self
            .wire
            .application
            .as_mut()
            .ok_or(Error::Epoch(Epoch::Application))?;
        let key = match previous {
            Some(key) => key,
            None => {
                self.wire
                    .next
                    .as_mut()
                    .ok_or(Error::Epoch(Epoch::Application))?
                    .next_packet_keys()
                    .local
            }
        };
        self.phase = !self.phase;
        Ok(write.replace_packet(key))
    }

    pub(crate) fn next_packet_number(&self) -> u64 {
        self.numbers[2]
    }

    pub fn packet(&mut self, frames: &[u8]) -> Result<Vec<u8>, Error> {
        let mut header = vec![0x43 | (u8::from(self.phase) << 2)];
        header.extend(self.target.as_slice());
        let offset = header.len();
        let number = self.next_packet_number();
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
}
