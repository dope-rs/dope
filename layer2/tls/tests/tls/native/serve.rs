use crate::native::peer;
use dope::{queue, random, timer, wake};
use dope_manifold::{
    conn, desk,
    io::{self, layer},
    worker,
};
use o3::{data::bytes, proof::region};
use rustls::pki_types;
use std::{mem, num, os::unix};

pub(super) struct Start {
    pub(super) tls: std::net::TcpListener,
    pub(super) asks: std::net::TcpListener,
    pub(super) end: unix::net::UnixStream,
    pub(super) server: dope_tls::Door,
    pub(super) client: rustls::ClientConfig,
    pub(super) leaf: pki_types::CertificateDer<'static>,
    pub(super) to: Option<std::net::SocketAddr>,
}

pub(super) struct Host<'d> {
    server: dope_tls::Server<'d>,
    live: u16,
    pub(super) client: dope_tls::Client,
    pub(super) leaf: pki_types::CertificateDer<'static>,
    pub(super) pool: desk::Desk<'d, peer::Lane>,
}

impl worker::Host for Host<'_> {
    type Log = ();
}

impl<'d> desk::Lend<'d, peer::Lane> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, peer::Lane> {
        &mut self.pool
    }
}

fn count(n: u32) -> num::NonZeroU32 {
    num::NonZeroU32::new(n).expect("count")
}

impl Start {
    pub(super) fn run(self) {
        use dope::limit::Purse;
        use dope_sys::ring::{Depth, Plan};
        use dope_test::HOUSE;
        let plan = Plan {
            entries: Depth::fixed::<2048>(),
            returns: Depth::fixed::<4096>(),
            files: count(1030),
        };
        let mut store = (
            conn::Rooms::new::<Start>(count(1024)).expect("front"),
            conn::Rooms::new::<peer::Lane>(count(2)).expect("dial"),
            wake::Bell::new().expect("bell"),
            conn::Purse::new(
                Purse {
                    house: HOUSE,
                    line: count(1024),
                    tails: 1024,
                    windows: 256,
                    pool: 1 << 30,
                    workers: num::NonZeroU32::MIN,
                },
                &random::Seed::from_bytes([5; 16]),
            ),
        );
        queue::Ring::mount(&plan, &mut store, self).expect("mount");
    }
}

impl queue::Start for Start {
    type Store = (conn::Rooms, conn::Rooms, wake::Bell, conn::Purse);
    type Bed<'d> = (
        conn::Bed<'d, Self, worker::Zero>,
        (
            conn::Bed<
                'd,
                peer::Lane,
                worker::After<worker::Zero, conn::Conns<'d, Self, worker::Zero>>,
            >,
            mem::MaybeUninit<dope_tls::Line<'d>>,
        ),
    );
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d>,
        seed: region::Sprout<'d, ()>,
        (front, back, bell, purse): &'d mut Self::Store,
        (a, (b, turns)): &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope::random::{Domain, Salt};
        use dope_manifold::worker::Worker;
        use std::os::fd::AsFd;
        let salt = Salt::from_seed(
            &random::Seed::from_bytes([5; 16]),
            Domain::new(*b"tlsdials", 0),
        );
        let (mut pool, dial) = desk::Desk::open(seed, 1, salt, ());
        if let Some(to) = self.to {
            let group = pool.group(0).expect("group");
            group.aim(&mut pool, &[(&to).into()], None);
        }
        let mut host = Host {
            server: dope_tls::Server::new(self.server, turns.write(dope_tls::Line::new())),
            client: dope_tls::Client::new(self.client, "localhost".try_into().expect("name")),
            leaf: self.leaf,
            live: 0,
            pool,
        };
        let ports = ring.files(2).expect("ports");
        ring.install(ports.at(0), self.tls.as_fd()).expect("tls");
        ring.install(ports.at(1), self.asks.as_fd()).expect("plain");
        let door = conn::Listen::new([(ports.at(0), 8), (ports.at(1), 1)], (), purse);
        let main = front.mount(a, ring, door, &mut host).expect("listen");
        let lanes = back.mount(b, ring, dial, &mut host).expect("dial");
        let mut worker = Worker {
            ring,
            bell,
            host,
            kinds: (main, lanes),
        };
        worker.watch(&self.end).expect("watch");
        worker.run();
    }
}

impl io::Pace for Start {
    const READ: timer::Span = timer::Span::ms(10000);
    const WAIT: timer::Span = Self::READ;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = Some(timer::Span::ms(500));
    const UNITS: u32 = 32;
}

impl<'d> conn::Kind<'d> for Start {
    type Protocol = dope_tls::Wire<'d, dope_tls::Server<'d>, Door>;
    type Intake = conn::Pick<1024, 256>;
    type Pace = Self;
    type Door = conn::Listen<'d, (), 2>;
    const BESIDE: bool = false;
}

pub(super) enum Door {
    Asks,
    Http(Http),
}

impl<'d> layer::Secure<'d, dope_tls::Server<'d>> for Door {
    fn tls(host: &mut Host<'d>, _: &mut (), door: u8) -> Option<dope_tls::Server<'d>> {
        (door == 0).then(|| host.server.clone())
    }
}

impl<'d> io::Protocol<'d> for Door {
    type Host = Host<'d>;
    type Hold = ();
    type Work = desk::Wait<'d, peer::Lane>;
    type Load = &'static [u8];
    type Error = io::Step;
    const RX: usize = 32768;
    const TX: usize = 65536;
    const DUPLEX: bool = false;
    const FIRST: bool = false;

    fn open(host: &mut Host<'d>, _: &mut (), from: io::Origin<'_>) -> Self {
        assert_eq!(from.leaf, None, "a client that shows no certificate");
        if from.door == 0 {
            host.live += 1;
            Self::Http(Http::Head(0))
        } else {
            Self::Asks
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            host,
            work,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, Self::Error> {
        use std::num::NonZeroU16;
        if let Self::Http(http) = self {
            return http.turn(wire);
        }
        let mut space = wire.out.space();
        let Some(&head) = wire.input.bytes().first_chunk() else {
            return Ok(if wire.input.is_empty() {
                io::Step::Rest.into()
            } else {
                io::Step::Read.into()
            });
        };
        let bytes = if let Some(n) = NonZeroU16::new(u16::from_be_bytes(head)) {
            use dope_manifold::desk::Look;
            match work.keep().look(&host.pool) {
                Look::Idle(idle) => {
                    idle.ask(&mut host.pool, wire.seen.wake(), n);
                    return Ok(io::Step::Wait.into());
                }
                Look::Busy(_) => return Ok(io::Step::Wait.into()),
                Look::Done(answer, mut busy) => {
                    use crate::native::peer::Fault;
                    use dope_manifold::desk::Miss;
                    let reply = match answer {
                        Ok(()) => busy.take(n.get().into()),
                        Err(Fault::Tls(fault)) => {
                            assert!(fault.to_string().contains("nobody we trust"));
                            b"cert"
                        }
                        Err(Fault::Desk(Miss::Lost)) => b"lost",
                        Err(other) => panic!("desk {other:?}"),
                    };
                    busy.end();
                    space.put(reply)
                }
            }
        } else {
            space.put(&host.live.to_be_bytes())
        };
        bytes.or(Err(io::Step::Stuck))?;
        wire.input.take(2).expect("query");
        Ok(io::Step::Rest.into())
    }

    fn end(self, host: &mut Host<'d>, _: io::Cause<Self::Error>) {
        if let Self::Http(_) = self {
            host.live -= 1;
        }
    }
}

pub(super) enum Http {
    Head(usize),
    Post(Vec<u8>, usize, bool),
    Send(bytes::Rest<&'static [u8]>, bool),
}

impl Http {
    fn turn<'w, O: io::Out<'w, &'static [u8]>>(
        &mut self,
        wire: &mut io::Io<'w, '_, O>,
    ) -> Result<io::Pause, io::Step> {
        if let Self::Head(at) = self {
            use crate::native::DATA;
            let data = wire.input.bytes();
            if data.is_empty() {
                return Ok(io::Step::Rest.into());
            }
            let Some(end) = data.windows(4).skip(*at).position(|w| w == b"\r\n\r\n") else {
                *at = data.len().saturating_sub(3);
                return Ok(io::Step::Read.into());
            };
            let len = *at + end + 4;
            let mut lines = str::from_utf8(&data[..len])
                .or(Err(io::Step::Stuck))?
                .lines();
            let line = lines.next().ok_or(io::Step::Stuck)?;
            let mut close = false;
            let mut size = None;
            for field in lines {
                if field.eq_ignore_ascii_case("connection: close") {
                    close = true;
                } else if let Some((name, value)) = field.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    size = value.trim().parse().ok();
                }
            }
            let post = line == "POST /echo HTTP/1.1";
            let n: usize = if post {
                size
            } else {
                line.strip_prefix("GET /")
                    .and_then(|s| s.strip_suffix(" HTTP/1.1"))
                    .and_then(|s| s.parse().ok())
            }
            .ok_or(io::Step::Stuck)?;
            let body = DATA.get(..n).ok_or(io::Step::Stuck)?;
            wire.input.take(len).expect("head");
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {n}\r\n\r\n");
            let said = wire.out.space().put(head.as_bytes());
            said.or(Err(io::Step::Stuck))?;
            if post {
                *self = Self::Post(Vec::with_capacity(n), n, close);
            } else if n <= 12000 {
                let said = wire.out.space().put(body);
                said.or(Err(io::Step::Stuck))?;
                *at = 0;
                return Ok(over(close));
            } else {
                *self = Self::Send(body.into(), close);
            }
        }
        use dope_manifold::io::Text;
        let close = match self {
            Self::Post(body, left, close) => {
                if body.len() < *left {
                    let n = wire.input.bytes().len().min(*left - body.len());
                    body.extend_from_slice(wire.input.take(n).expect("part"));
                    if body.len() < *left {
                        return Ok(io::Step::Read.into());
                    }
                }
                let mut at = body.len() - *left;
                let said = wire.out.send(Text::Bytes(body, &mut at));
                *left = body.len() - at;
                if let Err(step) = said {
                    return Ok(step.into());
                }
                *close
            }
            Self::Send(body, close) => {
                if let Err(step) = wire.out.send(Text::Load(body)) {
                    return Ok(step.into());
                }
                *close
            }
            Self::Head(_) => return Err(io::Step::Stuck),
        };
        *self = Self::Head(0);
        Ok(over(close))
    }
}

fn over(close: bool) -> io::Pause {
    if close {
        io::Step::Close.into()
    } else {
        io::Step::Rest.into()
    }
}
