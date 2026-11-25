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
        handler::{self, Application, failures, retire, send},
    },
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, terminal};
use dope_manifold::network::wire::receive::{batch, mode};
use dope_manifold::network::wire::send::{Context, Policy, Prepared, Source, Storage, reclaim};
use dope_manifold::network::wire::send::progress::Plan;
use dope_manifold::network::wire::send::raw::Payload;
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

    fn finish<'d, T>(
        &self,
        output: T,
        end: terminal::Both<'_, terminal::Error<'d, Self>>,
    ) -> terminal::Processed<T>
    where
        Self: 'd,
    {
        if self.eof_on_ready && self.is_ready() {
            end.eof(output)
        } else {
            end.output(output)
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
        end: terminal::Both<'_, terminal::Error<'w, Preamble<F>>>,
    ) -> terminal::Processed<batch::Produced<'id, Self::Batch<'input>>>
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
        end: terminal::Both<'_, terminal::Error<'w, Preamble<F>>>,
    ) -> terminal::Processed<Option<Self::Cursor<'w, 'd>>>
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

impl<F> Policy<Preamble<F>> for Send
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin,
{
    type Reclaim = reclaim::OnSubmit;

    fn prepare<'a, 'd, ID: Identity + 'd, I: Source<'a>>(
        context: Context<'a, 'd, ID, Preamble<F>, Storage<'a, Buffer<1024>>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, Preamble<F>>>,
    ) -> terminal::Processed<Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        let used = plain.bytes();
        if !wire.is_ready() || !send.bytes.is_empty() || send.bytes.available() <= used.into_raw() {
            return end.output(send.buffered());
        }
        let mut plan = Plan::new(send, plain);
        let (store, mut input) = plan.parts();
        let mut parts = input.take(used.into_raw());
        (wire.observe)(Event::Write(store.bytes.write_slice(&[PREFIX])));
        if !I::VECTORED && used.is_zero() {
            (wire.observe)(Event::Write(store.bytes.write_slice(&[])));
        }
        for part in parts.take() {
            (wire.observe)(Event::Write(store.bytes.write_slice(part.bytes())));
        }
        parts.commit();
        end.output(plan.finish())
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

impl<'d, ID: Identity, F> Application<'d, ID> for App<'_, F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'd,
{
    type Conn = u8;
    type Build = convert::Infallible;
    type Wire = Preamble<F>;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type Input = Borrowed;
    type Send = send::Run;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn accept(
        self: Pin<&mut Self>,
        conn: conn::Ctx<'_, '_, '_, '_, '_, 'd, ID, Preamble<F>, u8>,
    ) -> Outcome {
        conn.wake_target().wake();
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        mut conn: conn::Ctx<'e, '_, '_, '_, '_, 'd, ID, Preamble<F>, u8>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        for frame in this.frames.iter().skip(usize::from(*conn.state())) {
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let result = match conn.try_prefix(driver, &mut output_slot) {
                Ok(mut output) => {
                    let (state, mut prefix) = output.get_mut().parts();
                    prefix.write_slice(frame).unwrap();
                    *state += 1;
                    write::Output::finish(output, write::End::Open)
                        .expect("prefix publication");
                    Ok(())
                }
                Err(cause) => Err(cause),
            };
            (this.observe)(Event::Enqueued(result));
        }
    }

    fn eof(
        self: Pin<&mut Self>,
        _: conn::Ctx<'_, '_, '_, '_, '_, 'd, ID, Preamble<F>, u8>,
        end: End,
        _: &mut driver::Context<'_, 'd>,
    ) {
        (self.observe)(Event::Eof(end));
    }

    fn close<'e>(self: Pin<&mut Self>, _: conn::Ctx<'e, '_, '_, '_, '_, 'd, ID, Preamble<F>, u8>) {
        self.get_mut().gate.hit();
    }
}

impl<'d, ID: Identity, F> send::Drive<'d, ID> for App<'_, F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'd,
{
    fn send(
        self: Pin<&mut Self>,
        mut conn: conn::Ctx<'_, '_, '_, '_, '_, 'd, ID, Preamble<F>, u8>,
        _: &mut driver::Context<'_, 'd>,
    ) {
        let sent = conn.state_mut();
        if usize::from(*sent) == self.frames.len() {
            conn.close_after();
        }
    }
}

impl<'d, ID: Identity, F> handler::Borrowed<'d, ID> for App<'_, F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'd,
{
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        _: conn::Ctx<'_, '_, '_, '_, '_, 'd, ID, Preamble<F>, u8>,
        chunk: R,
        _: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        (self.observe)(Event::Chunk(chunk.as_ref()));
        Outcome::Continue
    }
}
