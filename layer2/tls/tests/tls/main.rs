mod back;
mod certs;
mod dial;
mod doors;
mod ends;
mod hello;
mod lent;
mod line;
mod native;
mod packet;
mod path;
mod peer;
mod pin;
mod records;
mod resume;
mod server;

use dope::wake;
use dope_manifold::{
    io::{self, layer},
    keep, worker,
};
use dope_test::play;
use std::{convert, fmt, sync};

struct Host<'d> {
    server: Option<dope_tls::Server<'d>>,
    client: dope_tls::Client,
    plain: bool,
    ends: Vec<io::Cause<convert::Infallible>>,
    broken: Vec<String>,
}

impl worker::Host for Host<'_> {
    type Log = dope_test::Told;
}

impl<'d> layer::Secure<'d, dope_tls::Server<'d>> for Echo {
    fn tls(host: &mut Host<'d>, _: &mut Plan, _: u8) -> Option<dope_tls::Server<'d>> {
        host.server.clone()
    }

    fn broken(host: &mut Host<'d>, fault: layer::Fault) {
        host.broken.push(fault.to_string());
    }
}

impl<'d> layer::Secure<'d, dope_tls::Client> for Echo {
    fn tls(host: &mut Host<'d>, _: &mut Plan, _: u8) -> Option<dope_tls::Client> {
        (!host.plain).then(|| host.client.clone())
    }

    fn broken(host: &mut Host<'d>, fault: layer::Fault) {
        host.broken.push(fault.to_string());
    }
}

struct Plan {
    size: usize,
    need: usize,
    head: usize,
    close: bool,
    fin: bool,
    seen: Seen,
}

struct Seen {
    data: Vec<u8>,
    sent: usize,
    sizes: Vec<usize>,
    ended: bool,
    closed: usize,
    ready: bool,
    alpn: Option<Vec<u8>>,
}

impl Plan {
    const fn new(size: usize) -> Self {
        Self {
            size,
            need: 0,
            head: 0,
            close: false,
            fin: false,
            seen: Seen {
                data: Vec::new(),
                sent: 0,
                sizes: Vec::new(),
                ended: false,
                closed: 0,
                ready: false,
                alpn: None,
            },
        }
    }
}

struct Echo;

impl<'d> io::Protocol<'d> for Echo {
    type Host = Host<'d>;
    type Hold = Plan;
    type Work = ();
    type Load = Vec<u8>;
    type Error = convert::Infallible;
    const RX: usize = 65536;
    const TX: usize = 110000;
    const DUPLEX: bool = true;
    const FIRST: bool = false;

    fn open(_: &mut Host<'d>, plan: &mut Plan, from: io::Origin<'_>) -> Self {
        plan.seen.ready = true;
        plan.seen.alpn = from.alpn.map(Vec::from);
        Self
    }

    fn turn<'w, O: io::Out<'w, Vec<u8>>>(
        &mut self,
        io::Turn { hold, io: wire, .. }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use dope_manifold::io::Text;
        use o3::data::bytes::Rest;
        let seen = &mut hold.seen;
        seen.ended = wire.seen.ended;
        if hold.fin {
            wire.out.fin();
            hold.fin = false;
            if !hold.close {
                return Ok(io::Step::Read.into());
            }
        }
        if hold.close {
            seen.closed += 1;
            return Ok(io::Step::Close.into());
        }
        let len = wire.input.bytes().len();
        seen.sizes.push(len);
        assert!(seen.sizes.len() < 200000);
        if len < hold.need {
            return Ok(io::Step::Read.into());
        }
        seen.data
            .extend_from_slice(wire.input.take(len).expect("seen"));
        if seen.data.len() < hold.size {
            return Ok(io::Step::Read.into());
        }
        if seen.sent == 0 && hold.head > 0 {
            if wire.out.space().put(&seen.data[..hold.head]).is_err() {
                return Ok(wire.out.tide().full().into());
            }
            seen.sent = hold.head;
        }
        let mut rest = Rest::from(seen.data.clone());
        rest.take(seen.sent);
        let said = wire.out.send(Text::Load(&mut rest));
        seen.sent = seen.data.len() - rest.as_ref().len();
        Ok(said.err().unwrap_or(io::Step::Rest).into())
    }

    fn end(self, host: &mut Host<'d>, cause: io::Cause<Self::Error>) {
        host.ends.push(cause);
    }
}

type Accept<'d> = Row<'d, dope_tls::Wire<'d, dope_tls::Server<'d>, Echo>>;
type Dial<'d> = Row<'d, dope_tls::Wire<'d, dope_tls::Client, Echo>>;

struct Row<'d, T: io::Protocol<'d>> {
    tls: T,
    plan: T::Hold,
    wire: play::Wire<'d>,
    work: T::Work,
    message: keep::Message,
}

fn make<'d, H, T: keep::Keep<'d, H>>(host: &mut H) -> T {
    T::make(host, &mut Default::default())
}

impl<'d, T: io::Protocol<'d, Load = Vec<u8>>> Row<'d, T> {
    fn new(host: &mut T::Host, wake: wake::Wake<'d>, size: usize, mut plan: T::Hold) -> Self {
        let from = io::Origin {
            door: 0,
            peer: None,
            alpn: None,
            leaf: None,
        };
        let mut wire = play::Wire::new(wake, 1 << 18);
        wire.output.bytes = vec![0; size].into_boxed_slice();
        wire.units = u32::MAX;
        Self {
            tls: T::open(host, &mut plan, from),
            plan,
            wire,
            work: make(host),
            message: keep::Message::default(),
        }
    }

    fn run(&mut self, host: &mut T::Host) -> Result<keep::Said, T::Error> {
        use dope_test::Clock;
        self.wire.now = Clock::at(self.wire.now.ns() + 1);
        let site = (&mut self.plan, host);
        self.message
            .run(&mut self.work, &mut self.tls, site, &mut self.wire.lend())
    }

    fn step(&mut self, host: &mut T::Host) -> io::Step
    where
        T::Error: fmt::Debug,
    {
        self.run(host).expect("turn").pause.step
    }
}

impl<'d, T> Row<'d, T>
where
    T: io::Protocol<'d, Hold = Plan, Load = Vec<u8>>,
    T::Error: fmt::Debug,
{
    fn shake(&mut self, host: &mut T::Host, peer: &mut rustls::Connection) {
        for _ in 0..12 {
            use crate::peer::{read, send};
            self.wire.input.land(&send(peer));
            self.step(host);
            read(peer, &self.wire.output.send(usize::MAX));
            if self.plan.seen.ready && !peer.wants_write() && !peer.is_handshaking() {
                return;
            }
        }
        panic!("handshake");
    }
}

fn open<'d>(
    bell: &'d wake::Bell,
    line: &'d dope_tls::Line<'d>,
    pair: &peer::Pair,
) -> (Host<'d>, Accept<'d>, rustls::Connection) {
    let mut host = pair.host(Some(line));
    let mut row = Accept::new(&mut host, bell.wake(0), 65536, Plan::new(0));
    let mut conn = pair.peer(false);
    row.shake(&mut host, &mut conn);
    (host, row, conn)
}

fn body(size: usize) -> Vec<u8> {
    (0..size).map(|at| (at * 7 + size) as u8).collect()
}

fn names<const N: usize>(names: [&str; N]) -> rcgen::CertificateParams {
    rcgen::CertificateParams::new(names.map(str::to_owned)).expect("names")
}

fn issue(
    names: rcgen::CertificateParams,
    alg: &'static rcgen::SignatureAlgorithm,
) -> (rcgen::Certificate, rcgen::KeyPair) {
    let key = rcgen::KeyPair::generate_for(alg).expect("key");
    (names.self_signed(&key).expect("certificate"), key)
}

fn save(dir: &std::path::Path, pair: (rcgen::Certificate, rcgen::KeyPair)) -> rcgen::Certificate {
    use std::fs::write;
    let (leaf, key) = pair;
    write(dir.join("cert"), leaf.pem()).expect("cert");
    write(dir.join("key"), key.serialize_pem()).expect("key");
    leaf
}

fn shake(
    server: sync::Arc<rustls::ServerConfig>,
    client: sync::Arc<rustls::ClientConfig>,
    name: &'static str,
) -> Result<(rustls::ServerConnection, rustls::ClientConnection), rustls::Error> {
    let mut peer = rustls::ClientConnection::new(client, name.try_into().expect("name"))?;
    let tickets = server.send_tls13_tickets;
    let mut host = rustls::ServerConnection::new(server)?;
    let mut wire = Vec::new();
    for _ in 0..4 {
        wire.clear();
        peer.write_tls(&mut wire).expect("offer");
        host.read_tls(&mut &wire[..]).expect("input");
        let result = host.process_new_packets();
        if result.is_ok() && tickets == 0 && !peer.is_handshaking() && !host.is_handshaking() {
            assert!(!host.wants_write());
        }
        wire.clear();
        host.write_tls(&mut wire).expect("answer");
        peer.read_tls(&mut &wire[..]).expect("input");
        let reply = peer.process_new_packets();
        if result.is_err() {
            assert!(matches!(reply, Err(rustls::Error::AlertReceived(_))));
        }
        result?;
        reply?;
        if !peer.wants_write() && !host.wants_write() {
            assert!(!peer.is_handshaking() && !host.is_handshaking());
            return Ok((host, peer));
        }
    }
    panic!("unfinished handshake")
}
