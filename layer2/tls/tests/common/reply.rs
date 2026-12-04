use std::net::IpAddr;
use o3::buffer::write::Sink as _;
use rustls::ServerConnection;
use std::{
    cell::Cell,
    convert,
    io::{self, Read as _},
    mem::MaybeUninit,
    net::Shutdown,
    pin::Pin,
};

use dope::core::{
    driver::Seed,
    driver::{
        self,
        route::{Identity, KeyTag},
        schedule::ready,
    },
    io::socket,
};
use dope::manifold::app::env::Bundle;
use dope::manifold::app::receive::{Borrowed, Outcome};
use dope::manifold::network::conn::egress::{self, exec};
use dope::manifold::network::listener::handler::{Application, events, failures};
use dope::manifold::network::listener::{Listener, conn, handler};
use dope::manifold::network::wire::terminal;
use dope::manifold::timing;
use dope::net::tcp::Tcp;
use dope_test::harness::{peer, signals::Gate};
use dope_tls::tls::Tls;
use o3::{
    buffer::{
        Residency as _,
        bytes::TryRetain,
        resident::{self, bound},
        storage::{self, Shared},
        write::consume,
    },
    mem::slot,
};

use conn::write::{self, error};

use crate::common::{
    fiber::Peer,
    native::{self, Error},
};

type Wire = Tls<ServerConnection>;

pub const LEN: usize = 50_000;
pub const CAPACITY_BODY: &[u8] = b"direct reply after ciphertext release";
pub const PREFIX: &[u8] = b"HTTP/1.1 200 OK\r\n\r\n";
const START: &[u8] = b"start";
const AFTER: &[u8] = b"after";

#[derive(Clone, Copy)]
pub enum Mode {
    Close,
    Local,
    Peer,
}

pub struct Reply<'r> {
    pub body: Vec<u8>,
    pub closes: Gate,
    pub observe: &'r dyn Fn(Event),
    pub mode: Mode,
}

pub enum Event {
    Open(dope_tls::Error),
    Wire((dope_tls::Error, Option<dope_tls::Error>)),
    Peer(socket::Error),
    Copy(storage::AllocError),
    Write(Result<(), error::Admission>),
    Header(consume::Error),
    Publication(egress::Failure),
    Missing(usize),
    Input(Vec<u8>),
    Eof(bool),
}

impl Reply<'_> {
    fn reply<'d, ID: Identity>(
        &self,
        conn: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<LEN>>,
        >,
        driver: &mut driver::Local<'d>,
    ) {
        let bytes = match Shared::try_copy(&self.body) {
            Ok(bytes) => bytes,
            Err(cause) => {
                (self.observe)(Event::Copy(cause));
                conn.close_after();
                return;
            }
        };
        let event = Self::send(
            conn,
            driver,
            storage::Shared::<resident::State<'_>>::from(bytes),
        );
        (self.observe)(event);
    }

    fn send<'d, ID: Identity, G: bound::Bound>(
        conn: &mut conn::Ctx<
            '_,
            '_,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<G>,
        >,
        driver: &mut driver::Local<'d>,
        bytes: storage::Shared<resident::State<'d>>,
    ) -> Event {
        let mut place = MaybeUninit::uninit();
        let event = match write::raw::Output::try_new(conn, driver, &mut place) {
            Ok(mut output) => {
                let head = output.get_mut().header().write_slice(PREFIX);
                match head {
                    Ok(()) => match write::raw::Output::try_publish(
                        write::raw::Output::stage(output, bytes),
                        (),
                        write::End::Open,
                    ) {
                        Ok(()) => Event::Write(Ok(())),
                        Err(cause) => Event::Publication(cause),
                    },
                    Err(cause) => Event::Header(cause),
                }
            }
            Err(cause) => Event::Write(Err(cause)),
        };
        event
    }
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for Reply<'_> {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<LEN>>;
    type Input = Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<LEN>>,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        (this.observe)(Event::Input(chunk.as_ref().to_vec()));
        if *state {
            return Outcome::CloseAfter;
        }
        *state = true;
        match this.mode {
            Mode::Close => {
                this.reply(&mut conn, driver);
                Outcome::CloseAfter
            }
            Mode::Local => {
                this.reply(&mut conn, driver);
                conn.shutdown();
                Outcome::Continue
            }
            Mode::Peer => Outcome::Continue,
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Activity<'w, 'd, ID, Self> for Reply<'_> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<LEN>>,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Eof(_) = reason {
            let this = self.get_mut();
            (this.observe)(Event::Eof(*state));
            if matches!(this.mode, Mode::Peer) {
                this.reply(&mut conn, driver);
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for Reply<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.get_mut().closes.hit();
        }
    }
}

impl<'r, 'w, 'd: 'w, ID: Identity> failures::Policy<'w, 'd, Reply<'r>, ID> for Reply<'r> {
    fn open_failed(app: Pin<&mut Reply<'r>>, cause: failures::Open<'w, Wire>) {
        (app.get_mut().observe)(match cause {
            failures::Open::Wire(cause) => Event::Open(cause.into_cause()),
            failures::Open::Peer(cause) => Event::Peer(cause),
        });
    }

    fn wire_failed<'e>(
        app: Pin<&mut Reply<'r>>,
        _: &mut bool,
        _: conn::Ctx<
            'e,
            'w,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<LEN>>,
        >,
        cause: terminal::Error<'w, Wire>,
    ) {
        (app.get_mut().observe)(Event::Wire(cause.into_parts()));
    }
}

pub struct Capacity<'r, 'd> {
    pub reply: Reply<'r>,
    pub bodies: [Option<storage::Shared<resident::State<'d>>>; 2],
    pub targets: &'r Cell<[Option<ready::Target<'d>>; 2]>,
    pub armed: &'r Cell<bool>,
    pub ready: Gate,
    pub observe: &'r dyn Fn(Change<'_>),
}

pub enum Change<'a> {
    Ready(egress::Pending),
    Activated(usize),
    Released {
        index: usize,
        body: &'a [u8],
        resident: usize,
        cause: handler::Disposition,
    },
}

impl<'w, 'd: 'w> Application<'w, 'd, KeyTag<0>> for Capacity<'_, 'd> {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<{ CAPACITY_BODY.len() }>>;
    type Input = Borrowed;

    fn released(
        self: Pin<&mut Self>,
        id: conn::Id<'d, KeyTag<0>>,
        body: slot::Occupied<'_, Self::Egress>,
        _: (),
        cause: handler::Disposition,
    ) {
        (self.get_mut().observe)(Change::Released {
            index: id.index().into_usize(),
            body: body.as_ref(),
            resident: body.resident(),
            cause,
        });
    }

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<{ CAPACITY_BODY.len() }>>,
        >,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        (this.reply.observe)(Event::Input(chunk.as_ref().to_vec()));
        (this.observe)(Change::Ready(conn.pending()));
        let mut targets = this.targets.get();
        targets[conn.id().index().into_usize()] = Some(conn.control().wake_target());
        this.targets.set(targets);
        this.ready.hit();
        Outcome::Continue
    }
}

impl<'w, 'd: 'w> events::Activity<'w, 'd, KeyTag<0>, Self> for Capacity<'_, 'd> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<{ CAPACITY_BODY.len() }>>,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.get_mut();
            if this.armed.get() && !*state {
                *state = true;
                let index = conn.id().index().into_usize();
                match this.bodies[index].take() {
                    Some(body) => match Reply::send(&mut conn, driver, body) {
                        event @ Event::Write(Ok(())) => {
                            (this.reply.observe)(event);
                            (this.observe)(Change::Activated(index));
                        }
                        event => (this.reply.observe)(event),
                    },
                    None => (this.reply.observe)(Event::Missing(index)),
                }
                conn.close_after();
            }
        }
    }
}

impl<'w, 'd: 'w> events::Closing<'w, 'd, KeyTag<0>, Self> for Capacity<'_, 'd> {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, KeyTag<0>>) {
        if let events::End::Closing(_) = end {
            self.get_mut().reply.closes.hit();
        }
    }
}

impl<'r, 'w, 'd: 'w> failures::Policy<'w, 'd, Capacity<'r, 'd>, KeyTag<0>> for Capacity<'r, 'd> {
    fn open_failed(app: Pin<&mut Capacity<'r, 'd>>, cause: failures::Open<'w, Wire>) {
        (app.get_mut().reply.observe)(match cause {
            failures::Open::Wire(cause) => Event::Open(cause.into_cause()),
            failures::Open::Peer(cause) => Event::Peer(cause),
        });
    }

    fn wire_failed<'e>(
        app: Pin<&mut Capacity<'r, 'd>>,
        _: &mut bool,
        _: conn::Ctx<
            'e,
            'w,
            'd,
            KeyTag<0>,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<{ CAPACITY_BODY.len() }>>,
        >,
        cause: terminal::Error<'w, Wire>,
    ) {
        (app.get_mut().reply.observe)(Event::Wire(cause.into_parts()));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'r, 'n, 'w, 'd: 'w> {
    #[pin]
    #[app]
    pub listener: Listener<'n, 'w, 'd, KeyTag<0>, Reply<'r>, Bundle<Tcp, Wire, timing::Throughput>>,
}

#[derive(Default)]
pub struct Records {
    pub tail: Vec<u8>,
    pub count: usize,
}

impl Records {
    pub fn push(&mut self, bytes: &[u8]) {
        self.tail.extend_from_slice(bytes);
        let mut used = 0;
        while self.tail.len() - used >= 5 {
            let body = u16::from_be_bytes([self.tail[used + 3], self.tail[used + 4]]) as usize;
            let len = 5 + body;
            if self.tail.len() - used < len {
                break;
            }
            used += len;
            self.count += 1;
        }
        self.tail.drain(..used);
    }
}

fn shut(peer: &mut Peer<'_>) -> Result<(), Error> {
    peer.tls.send_close_notify();
    native::write(&mut peer.tls, peer.socket)
}

impl Mode {
    pub fn run(
        self,
        socket: &peer::Stream<'_>,
        pubkey: [u8; 32],
    ) -> Result<(bool, Vec<u8>, Records), Error> {
        let mut peer = Peer::establish(socket, pubkey)?;
        peer.try_send(START)?;
        if matches!(self, Mode::Peer) {
            shut(&mut peer)?;
        }
        receive(peer, self)
    }
}

impl Capacity<'_, '_> {
    pub fn exchange(
        sockets: &mut [&peer::Stream<'_>; 2],
        pubkey: [u8; 32],
    ) -> Result<[(bool, Vec<u8>, Records); 2], Error> {
        let mut first = Peer::establish(sockets[0], pubkey)?;
        first.try_send(START)?;
        let mut second = Peer::establish(sockets[1], pubkey)?;
        second.try_send(START)?;
        Ok([receive(first, Mode::Close)?, receive(second, Mode::Close)?])
    }
}

fn receive(mut peer: Peer<'_>, mode: Mode) -> Result<(bool, Vec<u8>, Records), Error> {
    let mut got = Vec::new();
    let mut frames = Records::default();
    let mut input = [0u8; 16 * 1024];
    let mut closed = false;
    loop {
        let read = peer.socket.read(&mut input).map_err(Error::Peer)?;
        frames.push(&input[..read]);
        let mut bytes = &input[..read];
        loop {
            let used = peer.tls.read_tls(&mut bytes).map_err(Error::Io)?;
            if used != 0 {
                closed |= peer
                    .tls
                    .process_new_packets()
                    .map_err(Error::Tls)?
                    .peer_has_closed();
            }
            match peer.tls.reader().read_to_end(&mut got) {
                Ok(_) => {}
                Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => {}
                Err(cause) => return Err(Error::Io(cause)),
            }
            if bytes.is_empty() || used == 0 {
                break;
            }
        }
        if read == 0 {
            break;
        }
    }
    if matches!(mode, Mode::Local) {
        peer.try_send(AFTER)?;
        shut(&mut peer)?;
        peer.socket.shutdown(Shutdown::Write).map_err(Error::Peer)?;
    }
    Ok((closed, got, frames))
}
