use crate::common::suite::peers::packet::{CID, Error, Wire, bytes, frames};
use crate::common::{
    peer::{
        Initial,
        sealer::{self, Raw},
    },
    runtime::relay,
};
use dope_quic::{
    conn::Epoch,
    proto::param,
    security::{
        crypto::{self, Key, op},
        qkdf::origin,
        relay::Ticket,
    },
    wire::{
        frame::{self, decode::error::Fault},
        packet::{cid, decode, kind, long, short},
        varint::{self, VarInt},
    },
};
use dope_test::harness::peer::udp::Socket;
use o3::{buffer::write::Sink as _, mem::Rejected};
use rustls::{ClientConfig, ServerConfig, Side, pki_types::ServerName, quic};
use std::{
    mem,
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};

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
        let early = tls
            .zero_rtt_keys()
            .map(|keys| Raw::from_keys(keys, 0))
            .transpose()
            .map_err(Error::Key)?;
        let mut peer = from_tls(tls.into(), Side::Client, local, original, early)?;
        peer.wire.write(&mut peer.tls, peer.numbers[2])?;
        Ok(peer)
    }

    pub fn initial(&mut self) -> Result<Vec<u8>, Error> {
        let bytes = mem::take(&mut self.wire.output[0]);
        if bytes.is_empty() {
            return Err(Error::Empty(Epoch::Initial));
        }
        self.seal_initial(&bytes::crypto(VarInt::ZERO, &bytes)?)
    }

    fn seal_initial(&mut self, frames: &[u8]) -> Result<Vec<u8>, Error> {
        let packet = Initial::new(
            self.target.as_slice(),
            self.local.as_slice(),
            self.numbers[0],
        )
        .seal_with(frames, &mut self.initial.1)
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
        let (index, epoch) = if INITIAL {
            (0, Epoch::Initial)
        } else {
            (1, Epoch::Handshake)
        };
        self.received[index] = self.received[index].max(number + 1);
        if frames::handshake(self, epoch, data)? {
            let largest = VarInt::try_from(number).map_err(Error::VarInt)?;
            let packed = largest.pack();
            let width = packed.as_ref().len();
            let mut ack = [0; 12];
            ack[0] = frame::TYPE_ACK;
            ack[1..1 + width].copy_from_slice(packed.as_ref());
            let ack = &ack[..width + 4];
            let reply = if INITIAL {
                self.seal_initial(ack)?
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
        frames::early(body.as_slice(), expected, taken).map_err(Error::Frame)?;
        Ok(number)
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
        from_tls(tls.into(), Side::Server, local, original, None)
    }

    pub fn send(&mut self, socket: &Socket<'_>, remote: SocketAddr) -> Result<(), Error> {
        let initial = mem::take(&mut self.wire.output[0]);
        if !initial.is_empty() {
            let packet = self.seal_initial(&bytes::crypto(VarInt::ZERO, &initial)?)?;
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

fn from_tls(
    tls: quic::Connection,
    side: Side,
    local: cid::Id,
    original: cid::Id,
    early: Option<Raw>,
) -> Result<Session, Error> {
    let keys =
        sealer::INITIAL
            .map_err(Error::Key)?
            .keys(original.as_slice(), side, quic::Version::V1);
    Ok(Session {
        tls,
        wire: Wire {
            early,
            ..Wire::default()
        },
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
