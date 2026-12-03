pub mod sealer;

use dope_quic::{
    config,
    conn::{
        self,
        life::{accept, options, tls::clients},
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
use options::builder;
use packet::cid;
use rustls::pki_types::ServerName;
use std::{
    net::Ipv4Addr,
    time::{Duration, Instant},
};

pub(crate) fn raw(seed: u8) -> Result<(config::raw::Identity, [u8; 32]), dope_tls::Error> {
    let identity = config::raw::Identity::from_seed(&[seed; 32])?;
    let pin = identity.public_key();
    Ok((identity, pin))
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
        let draft = options::Options::builder().params(params);
        match self.local {
            Some([bidi, uni]) => draft.local_bidi(bidi).local_uni(uni),
            None => draft,
        }
        .try_build()
        .map_err(Setup::Options)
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

impl<'d> Connections<'d> {
    pub fn try_new(
        server: options::Options,
        client: options::Options,
        cid: cid::Id,
    ) -> Result<Self, Setup> {
        let (signing, key) = raw(0x39).map_err(Setup::Identity)?;
        let config = signing.server().map_err(Setup::Tls)?;
        let peer = config::raw::Identity::client(key).map_err(Setup::Tls)?;
        let mut server = accept::Authority::<0>::new(config, server)
            .map_err(Setup::Authority)?
            .accept::<Vec<u8>>(accept::Ids::initial(cid, cid, cid))
            .map_err(Setup::Accept)?;
        let name = ServerName::IpAddress(Ipv4Addr::LOCALHOST.into());
        let mut client = clients::Authority::try_new(peer, name)
            .map_err(|cause| Setup::Authority(cause.into()))?
            .connect::<0, Vec<u8>>(cid, cid, client)
            .map_err(Setup::Connect)?;
        let mut work = conn::Workspace::try_new().map_err(Setup::Workspace)?;
        let now = Instant::now();
        for _ in 0..6 {
            let (packets, result) = client.send(now);
            result.map_err(Setup::ClientOutput)?;
            for mut packet in packets {
                server
                    .recv(&mut work, packet.as_mut(), now)
                    .map_err(Setup::ServerInput)?;
            }
            let (packets, result) = server.send(now);
            result.map_err(Setup::ServerOutput)?;
            for mut packet in packets {
                client
                    .recv(&mut work, packet.as_mut(), now)
                    .map_err(Setup::ClientInput)?;
            }
        }
        if !client.view().is_ready() || !server.view().is_ready() {
            return Err(Setup::Handshake {
                client: client.view().state(),
                server: server.view().state(),
            });
        }
        Ok(Self(server, client, work))
    }
}

#[derive(Debug)]
pub enum Setup {
    Deadline(Instant, Duration),
    Params(param::Error),
    Options(builder::Invalid),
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
