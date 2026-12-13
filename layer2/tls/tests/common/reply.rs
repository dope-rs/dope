use dope::manifold::network::listener::native::Fixed;
use o3::buffer::write::Sink as _;
use rustls::ServerConnection;
use std::mem::MaybeUninit;
use std::{
    cell::{Cell, RefCell},
    convert,
    io::{self, Read as _},
    net::Shutdown,
    pin::Pin,
};

use dope::core::{
    dope_sys::io::socket::addr,
    driver::Seed,
    driver::{
        self,
        route::{Identity, KeyTag},
        schedule::ready,
    },
};
use dope::manifold::app::env::Bundle;
use dope::manifold::app::receive::{Borrowed, Delivery, Outcome};
use dope::manifold::network::conn::Stated;
use dope::manifold::network::conn::egress::{self, exec};
use dope::manifold::network::listener::handler::{Application, events, failures};
use dope::manifold::network::listener::{Listener, conn, handler, topology};
use dope::manifold::network::wire::terminal;
use dope::manifold::timing;
use dope::net::tcp::Tcp;
use dope_test::harness::{peer, signals::LocalGate};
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
type Ctx<'a, 'w, 'd, ID, G> = conn::Ctx<
    'a,
    'w,
    'd,
    conn::Bundle<'d, ID, Wire, storage::Shared<resident::State<'d>>, (), exec::Guaranteed<G>>,
>;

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
    pub body: &'r [u8],
    pub inputs: &'r RefCell<Vec<u8>>,
    pub eofs: &'r Cell<u32>,
    pub status: &'r Status,
    pub mode: Mode,
}

#[derive(Debug)]
pub enum Fault {
    Open(dope_tls::Error),
    Wire((dope_tls::Error, Option<dope_tls::Error>)),
    Peer(addr::Error),
    Copy(storage::AllocError),
    Send(Submit),
    Missing(usize),
}

#[derive(Debug)]
pub enum Submit {
    Write(error::Admission),
    Header(consume::Error),
    Publication(egress::Failure),
}

#[derive(Default)]
pub struct Status {
    pub closes: LocalGate,
    fault: RefCell<Option<Fault>>,
}

impl Status {
    fn fail(&self, fault: Fault) {
        self.fault.borrow_mut().get_or_insert(fault);
    }

    fn open(&self, cause: failures::Open<'_, Wire>) {
        self.fail(match cause {
            failures::Open::Wire(cause) => Fault::Open(cause.into_cause()),
            failures::Open::Peer(cause) => Fault::Peer(cause),
        });
    }

    pub fn check(&self) {
        assert!(
            self.fault.borrow().is_none(),
            "unexpected TLS event {:?}",
            self.fault.borrow()
        );
    }
}

impl Reply<'_> {
    fn reply<'d, ID: Identity>(
        &self,
        conn: &mut Ctx<'_, '_, 'd, ID, bound::AtMost<LEN>>,
        driver: &mut driver::Local<'d>,
    ) {
        let bytes = match Shared::try_copy(self.body) {
            Ok(bytes) => bytes,
            Err(cause) => {
                self.status.fail(Fault::Copy(cause));
                conn.close_after(Stated::Handler);
                return;
            }
        };
        if let Err(cause) = Self::send(conn, driver, bytes.into()) {
            self.status.fail(Fault::Send(cause));
        }
    }

    fn send<'d, ID: Identity, G: bound::Bound>(
        conn: &mut Ctx<'_, '_, 'd, ID, G>,
        driver: &mut driver::Local<'d>,
        bytes: storage::Shared<resident::State<'d>>,
    ) -> Result<(), Submit> {
        let mut backing = MaybeUninit::uninit();
        let mut output =
            write::Turn::try_admit::<false>(conn, driver, &mut backing).map_err(Submit::Write)?;
        output
            .get_mut()
            .header()
            .write_slice(PREFIX)
            .map_err(Submit::Header)?;
        write::Staged::try_publish(write::Turn::stage(output, bytes), (), write::End::Open)
            .map_err(Submit::Publication)
    }
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for Reply<'_> {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Wire;
    type Native = Fixed;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<LEN>>;
    type Input = Delivery<Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: Ctx<'_, 'w, 'd, ID, bound::AtMost<LEN>>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        this.inputs.borrow_mut().extend_from_slice(chunk.as_ref());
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
        mut conn: Ctx<'_, 'w, 'd, ID, bound::AtMost<LEN>>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Eof(_) = reason {
            let this = self.get_mut();
            assert!(*state, "EOF before input");
            this.eofs.set(this.eofs.get() + 1);
            if matches!(this.mode, Mode::Peer) {
                this.reply(&mut conn, driver);
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for Reply<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { .. } = end {
            self.get_mut().status.closes.handle().hit();
        }
    }
}

impl<'r, 'w, 'd: 'w, ID: Identity> failures::Policy<'w, 'd, Reply<'r>, ID> for Reply<'r> {
    fn open_failed(app: Pin<&mut Reply<'r>>, cause: failures::Open<'w, Wire>) {
        app.get_mut().status.open(cause);
    }

    fn wire_failed<'e>(
        app: Pin<&mut Reply<'r>>,
        _: &mut bool,
        _: Ctx<'e, 'w, 'd, ID, bound::AtMost<LEN>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        app.get_mut().status.fail(Fault::Wire(cause.into_parts()));
    }
}

pub struct Capacity<'r, 'd> {
    pub status: &'r Status,
    pub bodies: [Option<storage::Shared<resident::State<'d>>>; 2],
    pub targets: &'r Cell<[Option<ready::Target<'d>>; 2]>,
    pub starts: [*const u8; 2],
    pub budget: resident::Budget<'d>,
    pub direct: &'r Direct,
    pub forced: bool,
}

#[derive(Default)]
pub struct Direct {
    pub ready: LocalGate,
    pub started: LocalGate,
    pub armed: Cell<bool>,
    pub forcing: Cell<bool>,
    pub released: Cell<[bool; 2]>,
}

impl Direct {
    pub fn held(&self) -> usize {
        self.released
            .get()
            .into_iter()
            .filter(|&done| !done)
            .count()
            * CAPACITY_BODY.len()
    }
}

impl<'w, 'd: 'w> Application<'w, 'd, KeyTag<0>> for Capacity<'_, 'd> {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Wire;
    type Native = Fixed;
    type WireFailure = Self;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<{ CAPACITY_BODY.len() }>>;
    type Input = Delivery<Borrowed, false, false>;
    type Peer = ();

    fn released(
        self: Pin<&mut Self>,
        id: conn::Id<'d, KeyTag<0>>,
        body: slot::Occupied<'_, Self::Egress>,
        _: (),
        cause: handler::Disposition,
    ) {
        let this = self.get_mut();
        let index = id.index().into_usize();
        let expected = if this.direct.forcing.get() {
            handler::Disposition::Closed
        } else {
            handler::Disposition::Sent
        };
        assert!(cause == expected, "release disposition for peer {index}");
        assert_eq!(body.as_ref().as_ptr(), this.starts[index]);
        assert_eq!(body.as_ref(), CAPACITY_BODY);
        let mut done = this.direct.released.get();
        assert!(!done[index], "one release per output owner");
        assert_eq!(body.resident(), CAPACITY_BODY.len());
        assert_eq!(this.budget.resident(), this.direct.held());
        done[index] = true;
        this.direct.released.set(done);
    }

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: Ctx<'_, 'w, 'd, KeyTag<0>, bound::AtMost<{ CAPACITY_BODY.len() }>>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        assert_eq!(chunk.as_ref(), START);
        assert!(matches!(conn.pending(), egress::Pending::Absent));
        let mut targets = this.targets.get();
        targets[conn.id().index().into_usize()] = Some(conn.control().wake_target());
        this.targets.set(targets);
        this.direct.ready.handle().hit();
        Outcome::Continue
    }
}

impl<'w, 'd: 'w> events::Activity<'w, 'd, KeyTag<0>, Self> for Capacity<'_, 'd> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: Ctx<'_, 'w, 'd, KeyTag<0>, bound::AtMost<{ CAPACITY_BODY.len() }>>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.get_mut();
            if this.direct.armed.get() && !*state {
                *state = true;
                let index = conn.id().index().into_usize();
                match this.bodies[index].take() {
                    Some(body) => match Reply::send(&mut conn, driver, body) {
                        Ok(()) => {
                            this.direct.started.handle().hit();
                            let released = this.direct.released.get();
                            assert!(!released[index], "admission retains this owner");
                            if !this.forced {
                                assert_eq!(
                                    released, [false; 2],
                                    "both owners precede CQ settlement"
                                );
                            }
                        }
                        Err(cause) => this.status.fail(Fault::Send(cause)),
                    },
                    None => this.status.fail(Fault::Missing(index)),
                }
                conn.close_after(Stated::Handler);
            }
        }
    }
}

impl<'w, 'd: 'w> events::Closing<'w, 'd, KeyTag<0>, Self> for Capacity<'_, 'd> {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, KeyTag<0>>) {
        if let events::End::Closing { .. } = end {
            self.get_mut().status.closes.handle().hit();
        }
    }
}

impl<'r, 'w, 'd: 'w> failures::Policy<'w, 'd, Capacity<'r, 'd>, KeyTag<0>> for Capacity<'r, 'd> {
    fn open_failed(app: Pin<&mut Capacity<'r, 'd>>, cause: failures::Open<'w, Wire>) {
        app.get_mut().status.open(cause);
    }

    fn wire_failed<'e>(
        app: Pin<&mut Capacity<'r, 'd>>,
        _: &mut bool,
        _: Ctx<'e, 'w, 'd, KeyTag<0>, bound::AtMost<{ CAPACITY_BODY.len() }>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        app.get_mut().status.fail(Fault::Wire(cause.into_parts()));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'r, 'n, 'w, 'd: 'w> {
    #[pin]
    #[app]
    pub listener: Listener<
        'n,
        'w,
        'd,
        topology::Bundle<KeyTag<0>, Reply<'r>, Bundle<Tcp, Wire, timing::Throughput>>,
    >,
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
