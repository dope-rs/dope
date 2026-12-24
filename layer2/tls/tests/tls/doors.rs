use crate::peer;
use dope::wake;
use dope_manifold::io;
use rustls::{client, crypto};

type Version = &'static rustls::SupportedProtocolVersion;

/// a client that supports only these groups, with a key share for the first
fn knows<const N: usize>(names: [rustls::NamedGroup; N]) -> crypto::CryptoProvider {
    use dope_tls::Client;
    let mut provider = Client::provider();
    let all = crypto::aws_lc_rs::ALL_KX_GROUPS.iter();
    let known = names.map(|name| all.clone().find(|group| group.name() == name));
    provider.kx_groups = known.into_iter().flatten().copied().collect();
    provider
}

/// every group of rustls, with each version that supports it
fn each() -> Vec<(Version, rustls::NamedGroup)> {
    let groups = crypto::aws_lc_rs::ALL_KX_GROUPS;
    let mut all = Vec::new();
    for version in rustls::ALL_VERSIONS {
        let own = groups
            .iter()
            .filter(|group| group.usable_for_version(version.version));
        all.extend(own.map(|group| (*version, group.name())));
    }
    assert_eq!(all.len(), groups.len() + 3);
    all
}

/// sends its groups without a key share
#[derive(Debug)]
struct Mute;

impl client::KeyShareSelector for Mute {
    fn select_key_shares(
        &self,
        _: Option<usize>,
        _: &[&'static dyn crypto::SupportedKxGroup],
    ) -> client::KeyShareSelection {
        client::KeyShareSelection::new()
    }
}

/// a client connected to a door from `Server::config`
struct Meet<'d> {
    host: crate::Host<'d>,
    row: crate::Accept<'d>,
    conn: rustls::Connection,
}

impl<'d> Meet<'d> {
    fn new(
        bell: &'d wake::Bell,
        line: &'d dope_tls::Line<'d>,
        version: Version,
        (provider, is_mute): (crypto::CryptoProvider, bool),
    ) -> Self {
        use crate::{Plan, peer::Pair};
        use dope_test::{Cert, Dir};
        use dope_tls::{Certs, Server, Trust};
        use rustls::{ClientConfig, ClientConnection};
        let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "doors");
        let Cert { cert, key } = Cert::new(&dir).expect("pair");
        let roots = Trust::roots(Some(&cert)).expect("roots");
        let names = Certs::<()>::open([(cert, key)]).expect("names");
        let door = Server::config(names, &[], None).expect("door");
        let mut host = Pair::aes().host(None);
        host.server = Some(Server::new(door, line));
        let mut client = ClientConfig::builder_with_provider(provider.into())
            .with_protocol_versions(&[version])
            .expect("version")
            .with_root_certificates(roots)
            .with_no_client_auth();
        if is_mute {
            client.kx_selector = &Mute;
        }
        let name = "localhost".try_into().expect("name");
        let conn = ClientConnection::new(client.into(), name).expect("client");
        let row = crate::Accept::new(&mut host, bell.wake(0), 65536, Plan::new(0));
        Self {
            host,
            row,
            conn: conn.into(),
        }
    }

    /// the handshake completes with this group and data is echoed
    fn talk(&mut self, group: rustls::NamedGroup, kind: rustls::HandshakeKind) {
        use std::io::Write as _;
        self.row.shake(&mut self.host, &mut self.conn);
        let own = self.conn.negotiated_key_exchange_group();
        let own = (own.map(|own| own.name()), self.conn.handshake_kind());
        assert_eq!(own, (Some(group), Some(kind)));
        self.conn.writer().write_all(b"page").expect("ask");
        self.row.wire.input.land(&peer::send(&mut self.conn));
        assert_eq!(self.row.step(&mut self.host), io::Step::Rest);
        let page = self.row.wire.output.send(usize::MAX);
        assert_eq!(peer::read(&mut self.conn, &page), b"page");
        assert!(self.host.broken.is_empty());
    }
}

#[test]
fn alone() {
    let bell = wake::Bell::new().expect("bell");
    for (version, group) in each() {
        let line = dope_tls::Line::new();
        let mut meet = Meet::new(&bell, &line, version, (knows([group]), false));
        meet.talk(group, rustls::HandshakeKind::Full);
    }
}

/// the ClientHello comes in records of 100 bytes
#[test]
fn pieces() {
    let bell = wake::Bell::new().expect("bell");
    for (version, group) in each() {
        let line = dope_tls::Line::new();
        let mut meet = Meet::new(&bell, &line, version, (knows([group]), false));
        let hello = peer::send(&mut meet.conn);
        for part in hello[5..].chunks(100) {
            assert_eq!(meet.row.wire.output.end, 0);
            let head = [22, 3, 1, 0, part.len() as u8];
            meet.row.wire.input.land(&[&head, part].concat());
            meet.row.step(&mut meet.host);
        }
        let answer = meet.row.wire.output.send(usize::MAX);
        peer::read(&mut meet.conn, &answer);
        meet.talk(group, rustls::HandshakeKind::Full);
    }
}

/// a key share for one of our groups, next to a group rustls prefers
#[test]
fn named() {
    let bell = wake::Bell::new().expect("bell");
    let own = rustls::NamedGroup::X25519;
    let others = [rustls::NamedGroup::secp256r1, rustls::NamedGroup::secp384r1];
    for version in rustls::ALL_VERSIONS {
        for [one, other] in [others, [others[1], others[0]]] {
            let line = dope_tls::Line::new();
            let mut meet = Meet::new(&bell, &line, version, (knows([own, one, other]), false));
            meet.talk(own, rustls::HandshakeKind::Full);
        }
    }
}

/// a group no server supports
#[derive(Debug)]
struct Odd;

impl crypto::SupportedKxGroup for Odd {
    fn start(&self) -> Result<Box<dyn crypto::ActiveKeyExchange>, rustls::Error> {
        use rustls::crypto::aws_lc_rs::kx_group::X25519;
        X25519.start()
    }

    fn name(&self) -> rustls::NamedGroup {
        rustls::NamedGroup::X448
    }
}

/// a client without a key share gets a HelloRetryRequest, both hellos use one queue
#[test]
fn asked() {
    let bell = wake::Bell::new().expect("bell");
    for (version, group) in each() {
        use rustls::ProtocolVersion;
        let is_new = version.version == ProtocolVersion::TLSv1_3;
        let line = dope_tls::Line::new();
        let mut meet = Meet::new(&bell, &line, version, (knows([group]), true));
        let kind = if is_new {
            rustls::HandshakeKind::FullWithHelloRetryRequest
        } else {
            rustls::HandshakeKind::Full
        };
        meet.talk(group, kind);
    }
}

/// a hello without a supported group, alone and with a second message in its record
#[test]
fn nobody() {
    let bell = wake::Bell::new().expect("bell");
    for version in rustls::ALL_VERSIONS {
        for (more, alert) in [(&[][..], 40), (&[20, 0, 0, 0], 10)] {
            let line = dope_tls::Line::new();
            let mut provider = knows([]);
            provider.kx_groups.push(&Odd);
            let mut meet = Meet::new(&bell, &line, version, (provider, false));
            let mut hello = peer::send(&mut meet.conn);
            hello.extend(more);
            let size = (hello.len() - 5) as u16;
            hello[3..5].copy_from_slice(&size.to_be_bytes());
            meet.row.wire.input.land(&hello);
            assert_eq!(meet.row.step(&mut meet.host), io::Step::Close);
            let said = meet.row.wire.output.send(usize::MAX);
            assert_eq!(said, [21, 3, 3, 0, 2, 2, alert], "one alert");
        }
    }
}
