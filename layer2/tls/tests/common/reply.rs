use o3::buffer::write::Sink as _;
use std::{
    cell::Cell,
    convert,
    io::{self, Read as _},
    net::Shutdown,
    pin::Pin,
};

use dope::core::{
    driver::{
        Context,
        route::{Identity, KeyTag},
        schedule::ready,
    },
    io::socket,
    random::Seed,
};
use dope::manifold::app::env::Bundle;
use dope::manifold::app::receive::{Borrowed, End, Outcome};
use dope::manifold::network::listener::{Listener, conn, handler};
use dope::manifold::network::listener::handler::{Application, failures, retire, send};
use dope::manifold::timing;
use dope::manifold::network::connection::egress;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::{open, terminal};
use dope_test::harness::{peer, signals::Gate};
use dope_tls::tls::{Tls, roles::Server};
use o3::{
    buffer::{
        Residency as _,
        bytes::TryRetain,
        resident,
        storage::{self, Shared},
    },
};

use conn::write::{self, error};

use crate::common::fiber::{Connect, Peer};

type Wire = Tls<Server>;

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
    Input(Vec<u8>),
    Eof(bool),
}

impl Reply<'_> {
    fn reply<'d, ID: Identity>(
        &self,
        conn: &mut conn::Ctx<'_, '_, 'd, ID, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<LEN>>>,
        driver: &mut Context<'_, 'd>,
    ) {
        let bytes = match Shared::try_copy(&self.body) {
            Ok(bytes) => bytes,
            Err(cause) => {
                (self.observe)(Event::Copy(cause));
                conn.close_after();
                return;
            }
        };
        self.send(conn, driver, resident::Shared::from(bytes));
    }

    fn send<'d, ID: Identity, G: o3::buffer::resident::bound::Bound>(
        &self,
        conn: &mut conn::Ctx<'_, '_, 'd, ID, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<G>>,
        driver: &mut Context<'_, 'd>,
        bytes: resident::Shared<'d>,
    ) {
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let result = match conn.try_output(driver, &mut output_slot) {
            Ok(mut output) => {
                output.get_mut().header().write_slice(PREFIX).unwrap();
                write::Output::try_publish(write::Output::stage(output, bytes), (), write::End::Open)
                    .ok().expect("publication");
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        (self.observe)(Event::Write(result));
    }
}

impl<'d, ID: Identity> Application<'d, ID> for Reply<'_> {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type EgressTag = ();
    type EgressMode = egress::exec::Guaranteed<resident::bound::AtMost<LEN>>;
    type Input = Borrowed;
    type Send = send::Silent;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn eof(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<LEN>>>,
        _: End,
        driver: &mut Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        (this.observe)(Event::Eof(*state));
        if matches!(this.mode, Mode::Peer) {
            this.reply(&mut conn, driver);
        }
    }

    fn close(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: conn::Id<'d, ID>,
    ) {
        self.get_mut().closes.hit();
    }
}

impl<'r, 'w, 'd: 'w, ID: Identity> failures::Policy<'w, 'd, Reply<'r>, ID> for Reply<'r> {
    fn open_failed(app: Pin<&mut Reply<'r>>, cause: open::Error<'w, Wire>) {
        (app.get_mut().observe)(Event::Open(cause.into_cause()));
    }

    fn peer(app: Pin<&mut Reply<'r>>, cause: socket::Error) {
        (app.get_mut().observe)(Event::Peer(cause));
    }

    fn wire_failed<'e>(
        app: Pin<&mut Reply<'r>>,
        _: &mut bool,
        _: conn::Ctx<'e, 'w, 'd, ID, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<LEN>>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        (app.get_mut().observe)(Event::Wire(cause.into_parts()));
    }
}

impl<'d, ID: Identity> handler::Borrowed<'d, ID> for Reply<'_> {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<LEN>>>,
        chunk: R,
        driver: &mut Context<'_, 'd>,
    ) -> Outcome {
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

pub struct Capacity<'r, 'd> {
    pub reply: Reply<'r>,
    pub bodies: [Option<resident::Shared<'d>>; 2],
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

impl<'d> Application<'d, KeyTag<0>> for Capacity<'_, 'd> {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type EgressTag = ();
    type EgressMode = egress::exec::Guaranteed<resident::bound::AtMost<{ CAPACITY_BODY.len() }>>;
    type Input = Borrowed;
    type Send = send::Silent;

    fn released(
        self: Pin<&mut Self>,
        id: conn::Id<'d, KeyTag<0>>,
        body: o3::mem::slot::Occupied<'_, Self::Egress>,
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

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<'e, '_, 'd, KeyTag<0>, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<{ CAPACITY_BODY.len() }>>>,
        driver: &mut Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        if this.armed.get() && !*state {
            *state = true;
            let index = conn.id().index().into_usize();
            let body = this.bodies[index]
                .take()
                .expect("one reply owner per connection");
            this.reply.send(&mut conn, driver, body);
            (this.observe)(Change::Activated(index));
            conn.close_after();
        }
    }

    fn close(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: conn::Id<'d, KeyTag<0>>,
    ) {
        self.get_mut().reply.closes.hit();
    }
}

impl<'r, 'w, 'd: 'w> failures::Policy<'w, 'd, Capacity<'r, 'd>, KeyTag<0>> for Capacity<'r, 'd> {
    fn open_failed(app: Pin<&mut Capacity<'r, 'd>>, cause: open::Error<'w, Wire>) {
        (app.get_mut().reply.observe)(Event::Open(cause.into_cause()));
    }

    fn peer(app: Pin<&mut Capacity<'r, 'd>>, cause: socket::Error) {
        (app.get_mut().reply.observe)(Event::Peer(cause));
    }

    fn wire_failed<'e>(
        app: Pin<&mut Capacity<'r, 'd>>,
        _: &mut bool,
        _: conn::Ctx<'e, 'w, 'd, KeyTag<0>, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<{ CAPACITY_BODY.len() }>>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        (app.get_mut().reply.observe)(Event::Wire(cause.into_parts()));
    }
}

impl<'d> handler::Borrowed<'d, KeyTag<0>> for Capacity<'_, 'd> {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: conn::Ctx<'_, '_, 'd, KeyTag<0>, Wire, resident::Shared<'d>, (), egress::exec::Guaranteed<resident::bound::AtMost<{ CAPACITY_BODY.len() }>>>,
        chunk: R,
        _: &mut Context<'_, 'd>,
    ) -> Outcome {
        let this = self.get_mut();
        (this.reply.observe)(Event::Input(chunk.as_ref().to_vec()));
        (this.observe)(Change::Ready(conn.pending_output()));
        let mut targets = this.targets.get();
        targets[conn.id().index().into_usize()] = Some(conn.wake_target());
        this.targets.set(targets);
        this.ready.hit();
        Outcome::Continue
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'r, 'n, 'w, 'd: 'w> {
    #[pin]
    #[manifold]
    pub listener:
        Listener<'n, 'w, 'd, KeyTag<0>, Reply<'r>, Bundle<Tcp, Wire, timing::Throughput>>,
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

fn shut(peer: &mut Peer<'_>) -> Result<(), Connect> {
    peer.tls.send_close_notify();
    crate::common::native::write(&mut peer.tls, peer.socket)
}

pub fn run_client(
    socket: &peer::Stream<'_>,
    pubkey: [u8; 32],
    mode: Mode,
) -> Result<(bool, Vec<u8>, Records), Connect> {
    let mut peer = Peer::establish(socket, pubkey)?;
    peer.try_send(START)?;
    if matches!(mode, Mode::Peer) {
        shut(&mut peer)?;
    }

    receive(peer, mode)
}

pub fn run_pair(
    sockets: &mut [&peer::Stream<'_>; 2],
    pubkey: [u8; 32],
) -> Result<[(bool, Vec<u8>, Records); 2], Connect> {
    let mut first = Peer::establish(sockets[0], pubkey)?;
    first.try_send(START)?;
    let mut second = Peer::establish(sockets[1], pubkey)?;
    second.try_send(START)?;
    Ok([receive(first, Mode::Close)?, receive(second, Mode::Close)?])
}

fn receive(mut peer: Peer<'_>, mode: Mode) -> Result<(bool, Vec<u8>, Records), Connect> {
    let mut got = Vec::new();
    let mut frames = Records::default();
    let mut input = [0u8; 16 * 1024];
    let mut closed = false;
    loop {
        let read = peer.socket.read(&mut input).map_err(Connect::Peer)?;
        frames.push(&input[..read]);
        let mut bytes = &input[..read];
        loop {
            let used = peer.tls.read_tls(&mut bytes).map_err(Connect::Io)?;
            if used != 0 {
                closed |= peer
                    .tls
                    .process_new_packets()
                    .map_err(Connect::Tls)?
                    .peer_has_closed();
            }
            match peer.tls.reader().read_to_end(&mut got) {
                Ok(_) => {}
                Err(cause) if cause.kind() == io::ErrorKind::WouldBlock => {}
                Err(cause) => return Err(Connect::Io(cause)),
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
        peer.socket
            .shutdown(Shutdown::Write)
            .map_err(Connect::Peer)?;
    }
    Ok((closed, got, frames))
}
