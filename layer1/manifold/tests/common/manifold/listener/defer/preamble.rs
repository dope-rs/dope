use dope_manifold::network::connection::egress::exec::Fallible;
use std::{convert, pin::Pin};

use dope_core::{
    driver::{self, route::Identity},
    io::recv,
    random::Seed,
};
use dope_manifold::{
    app::receive::{Borrowed, End, Outcome},
    network::listener::{
        conn::{self, write, write::error},
        handler::{Application, failures},
    },
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::{batch, mode};
use dope_manifold::network::wire::send::reclaim;
use dope_test::harness::signals::Gate;
use o3::buffer::{
    bytes::TryRetain,
    resident,
    write::{
        Sink as _,
        consume::{self, Consume as _},
    },
};
use wire::receive::{eof, reserve};

use crate::common::Buffer;

pub const HANDSHAKE: &[u8] = b"hellohello";
pub const PREFIX: u8 = 0xa5;
pub const FRAMES: &[&[u8]] = &[b"PREAMBLE", b"SETTINGS"];

pub enum Event<'a> {
    Write(Result<(), consume::Error>),
    Input {
        expected: &'a [u8],
        actual: &'a [u8],
    },
    Consumed {
        expected: usize,
        actual: usize,
    },
    Enqueued(Result<(), error::Admission>),
    Chunk(&'a [u8]),
    Eof(End),
}

pub struct Preamble<F> {
    pub(crate) pending: usize,
    eof_on_ready: bool,
    observe: F,
}

impl<F> Preamble<F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin,
{
    pub(crate) fn is_ready(&self) -> bool {
        self.pending == HANDSHAKE.len()
    }

    fn finish<'w, 'd: 'w, T>(
        &self,
        output: T,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
    ) -> T
    where
        Self: 'w,
    {
        if self.eof_on_ready && self.is_ready() {
            {
                let output = output;
                end.eof();
                output
            }
        } else {
            {
                drop(end);
                output
            }
        }
    }
}

pub struct Recv;

pub struct Runtime<F>(pub(crate) F, pub(crate) bool);

impl<'w, 'd: 'w, ID: Identity + 'w, F> open::Runtime<'w, 'd, Preamble<F>, ID> for Runtime<F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'w,
{
    fn try_open(&mut self) -> Result<Option<(Preamble<F>, Buffer<1024>)>, open::Error<'w, Preamble<F>>> {
        let wire = Preamble {
            pending: 0,
            eof_on_ready: self.1,
            observe: self.0.clone(),
        };
        Ok(Some((wire, Buffer::default())))
    }
}

impl<F> receive::Policy<Preamble<F>> for Recv
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin,
{
    type Batch<'a>
        = batch::One<&'a [u8]>
    where
        Preamble<F>: 'a;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        Preamble<F>: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Enabled;
    type Publication = receive::publication::Decoded;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Preamble<F>>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Preamble<F>>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        Preamble<F>: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        let count = (HANDSHAKE.len() - wire.pending).min(bytes.len());
        (wire.observe)(Event::Input {
            expected: &HANDSHAKE[wire.pending..][..count],
            actual: &bytes[..count],
        });
        wire.pending += count;
        let bytes = &bytes[count..];
        if bytes.is_empty() {
            return wire.finish(capacity.maybe(None), end);
        }
        wire.finish(capacity.maybe(Some(bytes)), end)
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Preamble<F>>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> Option<Self::Cursor<'w, 'd>>
    where
        Preamble<F>: 'w,
        'd: 'w,
        'w: 'a,
    {
        let mut bytes = bytes;
        let wire = txn.into_wire();
        let count = (HANDSHAKE.len() - wire.pending).min(bytes.as_ref().len());
        (wire.observe)(Event::Input {
            expected: &HANDSHAKE[wire.pending..][..count],
            actual: &bytes.as_ref()[..count],
        });
        (wire.observe)(Event::Consumed {
            expected: count,
            actual: bytes.consume_max(count),
        });
        wire.pending += count;
        if bytes.as_ref().is_empty() {
            return wire.finish(None, end);
        }
        wire.finish(Some(bytes.into_shared()), end)
    }
}

pub struct Send;

impl<F> send::Policy<Preamble<F>> for Send
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin,
{
    type Reclaim = reclaim::OnSubmit;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Preamble<F>>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Preamble<F>: 'w,
    {
        let used = plain.bytes();
        let mut input = send::progress::Input::new(plain);
        let (wire, store) = ready.parts();
        if wire.is_ready() && store.bytes.is_empty() && store.bytes.available() > used.into_raw() {
            (wire.observe)(Event::Write(store.bytes.write_slice(&[PREFIX])));
            if !I::VECTORED && used.is_zero() {
                (wire.observe)(Event::Write(store.bytes.write_slice(&[])));
            }
            for part in input.take(used.into_raw()) {
                (wire.observe)(Event::Write(store.bytes.write_slice(part.bytes())));
            }
        }
        ready.submit_transformed::<_, false>(input)
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Preamble<F>>,
        sent: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> (send::Progress, send::Availability)
    where
        Preamble<F>: 'w,
    {
        ready.completed(sent);
        (
            ready.submit_buffered::<false>(),
            send::Availability::Unchanged,
        )
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Preamble<F>>,
        sent: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Preamble<F>>>,
    ) -> (send::Progress, send::Availability)
    where
        Preamble<F>: 'w,
    {
        ready.completed(sent);
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.submit_buffered::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Preamble<F>>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> send::Progress
    where
        Preamble<F>: 'w,
    {
        ready.submit_buffered::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Preamble<F>>,
        _: Option<terminal::Drain<'_, 'w, Preamble<F>>>,
    ) -> send::Progress
    where
        Preamble<F>: 'w,
    {
        ready.submit_buffered::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, Preamble<F>>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> send::Progress
    where
        Preamble<F>: 'w,
    {
        ready.idle::<false>()
    }
}

impl<F> wire::Spec for Preamble<F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin,
{
    type Connection<'d, ID: Identity + 'd>
        = Self
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = (F, bool)
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Runtime<F>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = Buffer<1024>
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Recv;
    type Send = Send;
}

pub struct App<'a, F> {
    pub(crate) frames: &'a [&'a [u8]],
    pub(crate) gate: Gate,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: Identity, F> Application<'w, 'd, ID> for App<'_, F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'd,
{
    type Conn = u8;
    type Build = convert::Infallible;
    type Wire = Preamble<F>;
    type WireFailure = failures::Close;
    type Egress = resident::Shared<'d>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;
    const NOTIFY: bool = true;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut u8,
        conn: conn::Ctx<'_, 'w, 'd, ID, Preamble<F>, resident::Shared<'d>, (), Fallible>,
    ) -> Outcome {
        conn.wake_target().wake();
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, Preamble<F>, resident::Shared<'d>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        for frame in this.frames.iter().skip(usize::from(*state)) {
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let result = match conn.try_prefix(driver, &mut output_slot) {
                Ok(mut output) => {
                    let mut prefix = output.get_mut().header();
                    prefix.write_slice(frame).unwrap();
                    *state += 1;
                    write::Output::finish(output, write::End::Open);
                    Ok(())
                }
                Err(cause) => Err(cause),
            };
            (this.observe)(Event::Enqueued(result));
        }
    }

    fn eof(
        self: Pin<&mut Self>,
        _: &mut u8,
        _: conn::Ctx<'_, 'w, 'd, ID, Preamble<F>, resident::Shared<'d>, (), Fallible>,
        end: End,
        _: &mut driver::Local<'d>,
    ) {
        (self.observe)(Event::Eof(end));
    }

    fn close(self: Pin<&mut Self>, _: &mut u8,
 _: conn::Id<'d, ID>) {
        self.get_mut().gate.hit();
    }

    fn send(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Preamble<F>, resident::Shared<'d>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) {
        let sent = state;
        if usize::from(*sent) == self.frames.len() {
            conn.close_after();
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut u8,
        _: conn::Ctx<'_, 'w, 'd, ID, Preamble<F>, resident::Shared<'d>, (), Fallible>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        (self.observe)(Event::Chunk(chunk.as_ref()));
        Outcome::Continue
    }
}
