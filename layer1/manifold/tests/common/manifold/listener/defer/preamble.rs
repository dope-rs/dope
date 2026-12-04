use std::net::IpAddr;
use {
    crate::common::Buffer,
    dope_core::{
        driver::{self, Seed, route::Identity},
        io::transfer,
    },
    dope_manifold::{
        app::receive::{Borrowed, Outcome},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                conn::{
                    self,
                    write::{self, error},
                },
                handler::{Application, events, failures},
            },
            wire::{
                self, failure, open,
                receive::{self, mode, publish},
                send::{self, progress, reclaim},
                terminal::{self, End},
            },
        },
    },
    dope_test::harness::signals::Gate,
    o3::buffer::{
        bytes::TryRetain,
        resident, storage,
        write::{
            Sink as _,
            consume::{self, Consume as _},
        },
    },
    std::{convert, mem::MaybeUninit, option, pin::Pin, task::Poll},
    wire::receive::{eof, reserve},
};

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
    fn try_open(
        &mut self,
    ) -> Result<Option<(Preamble<F>, Buffer<1024>)>, open::Error<'w, Preamble<F>>> {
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
        = option::IntoIter<&'a [u8]>
    where
        Preamble<F>: 'a;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        Preamble<F>: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Preamble<F>, mode::Disabled>
    where
        Preamble<F>: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Enabled;
    type Publication = publish::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: <Self::Reserve as reserve::Kind<Preamble<F>>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> Self::Batch<'input>
    where
        Preamble<F>: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let count = (HANDSHAKE.len() - wire.pending).min(bytes.len());
        (wire.observe)(Event::Input {
            expected: &HANDSHAKE[wire.pending..][..count],
            actual: &bytes[..count],
        });
        wire.pending += count;
        let bytes = &bytes[count..];
        if bytes.is_empty() {
            return wire.finish(None.into_iter(), end);
        }
        wire.finish(Some(bytes).into_iter(), end)
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: <Self::Reserve as reserve::Kind<Preamble<F>>>::Transaction<'a, 'w, 'd, ID>,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Preamble<F>>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Preamble<F>: 'w,
        'd: 'w,
        'w: 'a,
    {
        let mut bytes = bytes;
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
        wire.finish(Some(bytes.into()), end)
            .map(receive::Chunk::from_raw)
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
    type Reclaim = reclaim::OnSubmit;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let used = input.remaining();
        if wire.is_ready() && store.bytes.is_empty() && store.bytes.available() > used {
            (wire.observe)(Event::Write(store.bytes.write_slice(&[PREFIX])));
            for part in input.take(used) {
                (wire.observe)(Event::Write(store.bytes.write_slice(part.bytes())));
            }
        }
        Poll::Ready(Ok(()))
    }

    fn after_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Ok(()), send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (Poll::Ready(()), send::Availability::Unchanged)
    }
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
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;
    const NOTIFY: bool = true;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut u8,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Preamble<F>,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
    ) -> Outcome {
        conn.control().wake_target().wake();
        Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut u8,
        _: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Preamble<F>,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        (self.observe)(Event::Chunk(chunk.as_ref()));
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: Identity, F> events::Activity<'w, 'd, ID, Self> for App<'_, F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'd,
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Preamble<F>,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        match reason {
            events::Wake::Activate => {
                let this = self.get_mut();
                for frame in this.frames.iter().skip(usize::from(*state)) {
                    let mut slot = MaybeUninit::uninit();
                    let result = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot)
                    {
                        Ok(mut output) => {
                            let mut prefix = output.get_mut().header();
                            if let Err(cause) = prefix.write_slice(frame) {
                                (this.observe)(Event::Write(Err(cause)));
                                return;
                            }
                            *state += 1;
                            write::raw::Output::finish(output, write::End::Open);
                            Ok(())
                        }
                        Err(cause) => Err(cause),
                    };
                    (this.observe)(Event::Enqueued(result));
                }
            }
            events::Wake::Sent => {
                let sent = state;
                if usize::from(*sent) == self.frames.len() {
                    conn.close_after();
                }
            }
            events::Wake::Eof(end) => {
                (self.observe)(Event::Eof(end));
            }
            _ => {}
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F> events::Closing<'w, 'd, ID, Self> for App<'_, F>
where
    F: for<'a> Fn(Event<'a>) + Clone + Unpin + 'd,
{
    fn closing(self: Pin<&mut Self>, _: &mut u8, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.get_mut().gate.hit();
        }
    }
}
