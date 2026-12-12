pub mod sealer;
pub(crate) mod udp;

use dope_quic::conn::Packets;
use dope_quic::{
    config::keys,
    conn::{
        self,
        life::{
            accept,
            options::{self, Options},
            tls::clients,
        },
        output::transmit,
        stream,
    },
    errors::{Connect, SendFailure},
    proto::param,
    wire::{
        packet::{self, QUIC_V1},
        varint::{self, VarInt},
    },
};
use o3::{
    alloc,
    buffer::write::{Sink, consume},
};

use aws_lc_rs::hmac;
use packet::cid;
use std::{
    net::{Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

pub(crate) fn raw(seed: u8) -> Result<(keys::Identity, [u8; 32]), dope_tls::Error> {
    let identity = keys::Identity::from_seed(&[seed; 32])?;
    let pin = identity.public_key();
    Ok((identity, pin))
}

pub(crate) fn address_token(
    secret: &[u8; 32],
    from: SocketAddr,
    expiry: u64,
    nonce: &[u8],
) -> Vec<u8> {
    let SocketAddr::V4(from) = from else {
        panic!("the token fixtures bind IPv4");
    };
    let mut auth = b"qnewtoken\x04".to_vec();
    auth.extend_from_slice(&from.ip().octets());
    auth.extend_from_slice(&[0; 12]);
    auth.extend_from_slice(&from.port().to_be_bytes());
    auth.extend_from_slice(&[0; 8]);
    auth.extend_from_slice(&expiry.to_be_bytes());
    auth.extend_from_slice(nonce);
    let signed = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret), &auth);
    let mut token = expiry.to_be_bytes().to_vec();
    token.extend_from_slice(nonce);
    token.extend_from_slice(&signed.as_ref()[..16]);
    token
}

pub struct Config {
    stream: u64,
    conn: u64,
    bidi: u64,
    uni: u64,
    pub local: Option<[usize; 2]>,
}

impl Config {
    pub const fn new(stream: u64, conn: u64, bidi: u64, uni: u64) -> Self {
        Self {
            stream,
            conn,
            bidi,
            uni,
            local: None,
        }
    }

    pub fn try_build(&self) -> Result<options::Options, Setup> {
        use param::Set;

        let params = Set::builder()
            .idle_ms(30_000)
            .datagram(Some(65_535))
            .cid_limit(8)
            .initial_data(self.conn)
            .local_bidi(self.stream)
            .remote_bidi(self.stream)
            .stream_uni(self.stream)
            .bidi_count(self.bidi)
            .uni_count(self.uni)
            .try_build()
            .map_err(Setup::Params)?;
        let mut draft: options::Config = Default::default();
        draft.path.params = params;
        if let Some([bidi, uni]) = self.local {
            draft.streams.local_bidi = bidi;
            draft.streams.local_uni = uni;
        }
        Options::try_from(draft).map_err(Setup::Options)
    }
}

impl Default for Config {
    fn default() -> Self {
        Self::new(1 << 20, 1 << 20, 8, 8)
    }
}

pub struct Connections<'d>(
    pub conn::Machine<'d, 0, Vec<u8>, 0>,
    pub conn::Machine<'d, 0, Vec<u8>, 0>,
    pub conn::Workspace,
);

impl Connections<'_> {
    pub fn try_new(
        server: options::Options,
        client: options::Options,
        cid: cid::Id,
    ) -> Result<Self, Setup> {
        let (signing, key) = raw(0x39).map_err(Setup::Identity)?;
        let config = signing.server().map_err(Setup::Tls)?;
        let peer = keys::Identity::client(key).map_err(Setup::Tls)?;
        let mut server = accept::Authority::<0>::new(config, server)
            .map_err(Setup::Authority)?
            .accept::<Vec<u8>>(accept::Ids::initial(cid, cid, cid))
            .map_err(Setup::Accept)?;
        let mut client = clients::Authority::try_new((peer, Ipv4Addr::LOCALHOST))
            .map_err(|cause| Setup::Authority(cause.into()))?
            .connect::<0, Vec<u8>>(cid, cid, client)
            .map_err(Setup::Connect)?;
        let mut work = conn::Workspace::try_new().map_err(Setup::Workspace)?;
        let now = Instant::now();
        for _ in 0..6 {
            let (packets, result) = Packets::new(&mut client).send(now);
            result.map_err(Setup::ClientOutput)?;
            for mut packet in packets {
                Packets::new(&mut server)
                    .recv(&mut work, packet.as_mut(), now)
                    .map_err(Setup::ServerInput)?;
            }
            let (packets, result) = Packets::new(&mut server).send(now);
            result.map_err(Setup::ServerOutput)?;
            for mut packet in packets {
                Packets::new(&mut client)
                    .recv(&mut work, packet.as_mut(), now)
                    .map_err(Setup::ClientInput)?;
            }
        }
        if !client.view().output().lifecycle.state.is_ready()
            || !server.view().output().lifecycle.state.is_ready()
        {
            return Err(Setup::Handshake {
                client: client.view().output().lifecycle.state,
                server: server.view().output().lifecycle.state,
            });
        }
        Ok(Self(server, client, work))
    }
}

#[derive(Debug)]
pub enum Setup {
    Deadline(Instant, Duration),
    Params(param::Error),
    Options(options::Invalid),
    Workspace(alloc::Error),
    Identity(dope_tls::Error),
    Tls(dope_tls::Error),
    Id(consume::Error),
    Authority(Connect),
    Accept(Connect),
    Connect(Connect),
    ClientDatagram(SendFailure<Vec<u8>>),
    ClientOutput(transmit::Error),
    ServerInput(conn::Error),
    ServerOutput(transmit::Error),
    ClientInput(conn::Error),
    Stream(stream::Error),
    Handshake {
        client: conn::State,
        server: conn::State,
    },
}

#[derive(Debug)]
pub enum Wire {
    Key(sealer::NewError),
    Id(consume::Error),
    VarInt(varint::Error),
    Allocation(alloc::Error),
    Seal(sealer::SealError),
}

pub struct Initial<'a> {
    dcid: &'a [u8],
    scid: &'a [u8],
    token: &'a [u8],
    pn: u64,
}

impl<'a> Initial<'a> {
    pub const fn new(dcid: &'a [u8], scid: &'a [u8], pn: u64) -> Self {
        Self {
            dcid,
            scid,
            token: &[],
            pn,
        }
    }

    pub const fn token(mut self, token: &'a [u8]) -> Self {
        self.token = token;
        self
    }

    pub fn seal(self, frames: &[u8]) -> Result<Vec<u8>, Wire> {
        let mut seal =
            sealer::Raw::initial(self.dcid, rustls::Side::Client, self.pn).map_err(Wire::Key)?;
        self.seal_with(frames, &mut seal)
    }

    pub fn seal_with(self, frames: &[u8], seal: &mut sealer::Raw) -> Result<Vec<u8>, Wire> {
        let dcid = cid::Ref::new(self.dcid).map_err(Wire::Id)?;
        let scid = cid::Ref::new(self.scid).map_err(Wire::Id)?;
        let number = VarInt::try_from(self.pn).map_err(Wire::VarInt)?;
        let token = VarInt::try_from(self.token.len() as u64).map_err(Wire::VarInt)?;
        let mut header = Vec::new();
        header
            .write_slices([
                &[0xc3],
                &QUIC_V1.to_be_bytes(),
                &[dcid.len() as u8],
                dcid.into_slice(),
                &[scid.len() as u8],
                scid.into_slice(),
                token.pack().as_ref(),
                self.token,
            ])
            .map_err(Wire::Allocation)?;
        let mut payload = frames.to_vec();
        loop {
            let length = VarInt::try_from((payload.len() + 20) as u64).map_err(Wire::VarInt)?;
            let packed = length.pack();
            let minimum = (0x4000 | length.get() as u16).to_be_bytes();
            let encoded = if length.get() < 64 {
                &minimum[..]
            } else {
                packed.as_ref()
            };
            let padding = 1200usize
                .saturating_sub(header.len() + encoded.len() + 20)
                .saturating_sub(payload.len());
            if padding != 0 {
                payload.resize(payload.len() + padding, 0);
                continue;
            }
            header
                .write_slices([encoded, &number.get().to_be_bytes()[4..]])
                .map_err(Wire::Allocation)?;
            return seal
                .seal(&header, &payload, number.get(), header.len() - 4, 4)
                .map_err(Wire::Seal);
        }
    }
}
