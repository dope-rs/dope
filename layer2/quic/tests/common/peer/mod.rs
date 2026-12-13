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
    security::{relay::Ticket, secrets::Retry},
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
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};

pub(crate) fn raw(seed: u8) -> Result<(keys::Identity, [u8; 32]), dope_tls::Error> {
    let identity = keys::Identity::from_seed(&[seed; 32])?;
    let pin = identity.public_key();
    Ok((identity, pin))
}

fn address_mac(secret: &[u8; 32], domain: &[u8], from: SocketAddrV4) -> hmac::Context {
    let mut route = [0; 27];
    route[0] = 4;
    route[1..5].copy_from_slice(&from.ip().octets());
    route[17..19].copy_from_slice(&from.port().to_be_bytes());
    let mut mac = hmac::Context::with_key(&hmac::Key::new(hmac::HMAC_SHA256, secret));
    mac.update(domain);
    mac.update(&route);
    mac
}

pub(crate) fn retry_tag(
    secret: &[u8; 32],
    from: SocketAddrV4,
    prefix: &[u8],
    issued: &[u8],
    worker: Option<u8>,
) -> hmac::Tag {
    let mut mac = address_mac(secret, b"qretrytok", from);
    mac.update(prefix);
    mac.update(&[issued.len() as u8]);
    mac.update(issued);
    if let Some(index) = worker {
        mac.update(&[index]);
    }
    mac.sign()
}

pub(crate) fn retry_token(
    secret: &[u8; 32],
    from: SocketAddrV4,
    expiry: u64,
    original: &[u8],
    issued: &[u8],
) -> Vec<u8> {
    let mut token = Vec::with_capacity(9 + original.len() + 16);
    token.extend_from_slice(&expiry.to_be_bytes());
    token.push(original.len() as u8);
    token.extend_from_slice(original);
    let tag = retry_tag(secret, from, &token, issued, None);
    token.extend_from_slice(&tag.as_ref()[..16]);
    token
}

pub(crate) fn validation(secret: [u8; 32], required: bool) -> options::Validation {
    options::Validation {
        secret: Retry::new(secret),
        required,
    }
}

pub(crate) fn address_token(
    secret: &[u8; 32],
    from: SocketAddrV4,
    ticket: Option<Ticket>,
    expiry: u64,
    nonce: &[u8],
) -> Vec<u8> {
    let mut mac = match ticket {
        None => address_mac(secret, b"qnewtoken", from),
        Some(ticket) => {
            let mut mac = address_mac(secret, b"qnewtoken-relay", from);
            mac.update(ticket.as_bytes());
            mac
        }
    };
    let mut token = Vec::with_capacity(8 + nonce.len() + 16);
    token.extend_from_slice(&expiry.to_be_bytes());
    token.extend_from_slice(nonce);
    mac.update(&token);
    token.extend_from_slice(&mac.sign().as_ref()[..16]);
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

pub(crate) fn deliver(
    mut receiver: Packets<'_, '_, 0, Vec<u8>, 0>,
    work: &mut conn::Workspace,
    packets: impl IntoIterator<Item = impl AsMut<[u8]>>,
    now: Instant,
) -> Result<(), conn::Error> {
    for mut packet in packets {
        receiver.recv(work, packet.as_mut(), now)?;
    }
    Ok(())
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
            Self::exchange(&mut server, &mut client, &mut work, now)?;
        }
        let cli = client.view().output().lifecycle.state;
        let srv = server.view().output().lifecycle.state;
        if !cli.is_ready() || !srv.is_ready() {
            return Err(Setup::Handshake {
                client: cli,
                server: srv,
            });
        }
        Ok(Self(server, client, work))
    }

    pub(crate) fn exchange(
        server: &mut conn::Machine<'_, 0, Vec<u8>, 0>,
        client: &mut conn::Machine<'_, 0, Vec<u8>, 0>,
        work: &mut conn::Workspace,
        now: Instant,
    ) -> Result<(), Setup> {
        let (packets, result) = Packets::new(client).send(now);
        result.map_err(Setup::ClientOutput)?;
        deliver(Packets::new(server), work, packets, now).map_err(Setup::ServerInput)?;
        let (packets, result) = Packets::new(server).send(now);
        result.map_err(Setup::ServerOutput)?;
        deliver(Packets::new(client), work, packets, now).map_err(Setup::ClientInput)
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

pub(crate) fn early(dcid: &[u8], scid: &[u8]) -> Vec<u8> {
    let mut wire = Vec::with_capacity(1200 + 8 + dcid.len() + scid.len() + 32);
    wire.extend_from_slice(&[0xd3, 0, 0, 0, 1, dcid.len() as u8]);
    wire.extend_from_slice(dcid);
    wire.push(scid.len() as u8);
    wire.extend_from_slice(scid);
    wire.push(32);
    wire.extend_from_slice(&[0x5a; 32]);
    wire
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
