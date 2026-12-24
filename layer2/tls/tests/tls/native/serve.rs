use crate::native::peer;
use dope::{queue, timer, wake};
use dope_manifold::{conn, desk, io, worker};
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
        use dope_sys::ring::{Depth, Plan};
        let plan = Plan {
            entries: Depth::fixed::<2048>(),
            returns: Depth::fixed::<4096>(),
            files: count(1030),
        };
        let mut store = (
            conn::Rooms::new::<Start>(count(1024)).expect("front"),
            conn::Rooms::new::<peer::Lane>(count(2)).expect("dial"),
            wake::Bell::new().expect("bell"),
        );
        queue::Ring::mount(&plan, &mut store, self).expect("mount");
    }
}

impl queue::Start for Start {
    type Store = (conn::Rooms, conn::Rooms, wake::Bell);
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
        (front, back, bell): &'d mut Self::Store,
        (a, (b, turns)): &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope::random::{Domain, Salt, Seed};
        use dope_manifold::worker::Worker;
        use std::os::fd::AsFd;
        let salt = Salt::from_seed(&Seed::from_bytes([5; 16]), Domain::new(*b"tlsdials", 0));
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
        let door = conn::Listen::new(
            [(ports.at(0), 8), (ports.at(1), 1)],
            (),
            num::NonZeroU32::MIN,
        );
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

impl<'d> dope_tls::Secure<'d, dope_tls::Server<'d>> for Door {
    fn tls(host: &mut Host<'d>, _: &mut (), door: u8) -> Option<dope_tls::Server<'d>> {
        (door == 0).then(|| host.server.clone())
    }
}

impl<'d> io::Protocol<'d> for Door {
    type Host = Host<'d>;
    type Hold = ();
    type Work = desk::Wait<'d, peer::Lane>;
    type Load = &'static [u8];
    type Error = dope_manifold::io::Why;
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

    fn turn<I: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            host, work, mut io, ..
        }: io::Turn<'_, 'd, Self, I>,
    ) -> Result<io::Answer<I>, Self::Error> {
        use std::num::NonZeroU16;
        if let Self::Http(http) = self {
            return http.turn(io);
        }
        let wake = io.wake();
        let (mut input, mut space) = io.split(());
        let Some(&head) = input.bytes().first_chunk() else {
            return Ok(if input.is_empty() {
                io.rest()
            } else {
                io.read()
            });
        };
        let bytes = if let Some(n) = NonZeroU16::new(u16::from_be_bytes(head)) {
            use dope_manifold::desk::Look;
            match work.keep().look(&host.pool) {
                Look::Idle(idle) => {
                    idle.ask(&mut host.pool, wake, n);
                    return Ok(io.wait());
                }
                Look::Busy(_) => return Ok(io.wait()),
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
        bytes.map_err(|s| s.why())?;
        input.take(2).expect("query");
        Ok(io.rest())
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
    fn turn<'d, I: io::Io<'d, Peer = (), Load = &'static [u8]>>(
        &mut self,
        mut io: I,
    ) -> Result<io::Answer<I>, dope_manifold::io::Why> {
        if let Self::Head(at) = self {
            use crate::native::DATA;
            let mut input = io.input();
            let data = input.bytes();
            if data.is_empty() {
                return Ok(io.rest());
            }
            let Some(end) = data.windows(4).skip(*at).position(|w| w == b"\r\n\r\n") else {
                *at = data.len().saturating_sub(3);
                return Ok(io.read());
            };
            let len = *at + end + 4;
            let mut lines = str::from_utf8(&data[..len])
                .map_err(|_| dope_manifold::io::Why::Never)?
                .lines();
            let line = lines.next().ok_or(dope_manifold::io::Why::Never)?;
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
            .ok_or(dope_manifold::io::Why::Never)?;
            let body = DATA.get(..n).ok_or(dope_manifold::io::Why::Never)?;
            input.take(len).expect("head");
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {n}\r\n\r\n");
            io.space().put(head.as_bytes()).map_err(|s| s.why())?;
            if post {
                *self = Self::Post(Vec::with_capacity(n), n, close);
            } else if n <= 12000 {
                io.space().put(body).map_err(|s| s.why())?;
                *at = 0;
                return Ok(if close { io.close() } else { io.rest() });
            } else {
                *self = Self::Send(body.into(), close);
            }
        }
        let close = match self {
            Self::Post(body, left, close) => {
                let mut input = io.input();
                if body.len() < *left {
                    let n = input.bytes().len().min(*left - body.len());
                    body.extend_from_slice(input.take(n).expect("part"));
                    if body.len() < *left {
                        return Ok(io.read());
                    }
                }
                while *left > 0 {
                    match io.pour((), &body[body.len() - *left..]) {
                        Ok(n) => *left -= n,
                        Err(stall) => return Ok(io.again(stall)),
                    }
                }
                *close
            }
            Self::Send(body, close) => {
                if let Err(stall) = io.carry((), body) {
                    return Ok(io.again(stall));
                }
                *close
            }
            Self::Head(_) => return Err(dope_manifold::io::Why::Never),
        };
        *self = Self::Head(0);
        Ok(if close { io.close() } else { io.rest() })
    }
}
