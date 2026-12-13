use crate::common::manifold::listener::{awaken, observe_end};
use dope_core::driver::receive::Target;
use std::mem::MaybeUninit;
use {
    crate::common::Buffer,
    dope_core::driver::{self, Seed, route::Identity},
    dope_manifold::{
        app::receive::{Borrowed, Delivery, Outcome},
        network::{
            conn::{Stated, egress::exec::Fallible},
            listener::{
                conn::write,
                handler::{Application, events, failures},
            },
            wire::{
                self, failure, open,
                receive::{self, eof, mode, publish},
                send::{self, progress},
                terminal::{self, End},
            },
        },
    },
    dope_test::harness::signals::Gate,
    o3::buffer::{
        bytes::TryRetain,
        resident, storage,
        write::{Sink as _, consume::Consume as _},
    },
    std::{convert, option, pin::Pin, task::Poll},
};

pub const HANDSHAKE: &[u8] = b"hellohello";
pub const PREFIX: u8 = 0xa5;
pub const FRAMES: &[&[u8]] = &[b"PREAMBLE", b"SETTINGS"];

pub struct Preamble {
    pending: usize,
    wrote: Option<Gate>,
}

impl Preamble {
    fn consume(&mut self, bytes: &[u8]) -> usize {
        let left = &HANDSHAKE[self.pending..];
        let count = left.len().min(bytes.len());
        assert_eq!(&bytes[..count], &left[..count]);
        self.pending += count;
        count
    }

    fn finish<'w, 'd: 'w>(
        &self,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) {
        if self.wrote.is_some() && self.pending == HANDSHAKE.len() {
            end.eof();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Preamble, ID> for Option<Gate> {
    fn try_open(&mut self) -> Result<Option<(Preamble, Buffer<1024>)>, open::Error<'w, Preamble>> {
        let wire = Preamble {
            pending: 0,
            wrote: self.clone(),
        };
        Ok(Some((wire, Buffer::default())))
    }
}

pub struct Recv;

impl receive::Policy<Preamble> for Recv {
    type Batch<'a> = option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Preamble, crate::common::Open, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = ();
    type Credit = mode::Disabled;
    type Discard = mode::Enabled;
    type Publication = publish::Decoded;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Preamble,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Preamble>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        let bytes = &bytes[wire.consume(bytes)..];
        wire.finish(end);
        (!bytes.is_empty()).then_some(bytes).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Preamble,
        mut bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Preamble>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        let count = wire.consume(bytes.as_ref());
        assert_eq!(bytes.consume_max(count), count);
        let output = if bytes.as_ref().is_empty() {
            None
        } else {
            Some(bytes.into())
        };
        wire.finish(end);
        output
    }
}

impl wire::Spec for Preamble {
    type Connection<'d, ID: Identity + 'd> = Self;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Option<Gate>;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Option<Gate>
    where
        'd: 'w;
    type SendStorage<'d> = Buffer<1024>;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Recv;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let used = input.remaining();
        if wire.pending == HANDSHAKE.len()
            && store.bytes.is_empty()
            && store.bytes.available() > used
        {
            assert_eq!(store.bytes.write_slice(&[PREFIX]), Ok(()));
            for part in input.take(used) {
                assert_eq!(store.bytes.write_slice(part.bytes()), Ok(()));
            }
            if let Some(wrote) = &wire.wrote {
                wrote.hit();
            }
        }
        Poll::Ready(Ok(()))
    }
}

pub struct App<'a> {
    pub(crate) frames: &'a [&'a [u8]],
    pub(crate) gate: &'a Gate,
    pub(crate) early: Option<(&'a Gate, &'a Gate)>,
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for App<'_> {
    type Conn = u8;
    type Build = convert::Infallible;
    type Wire = Preamble;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Delivery<Borrowed, false, false>;
    type Peer = ();
    const NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(0)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut u8,
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        awaken(conn.control().wake_target())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut u8,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Activity<'w, 'd, ID, Self> for App<'_> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut u8,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        match reason {
            events::Wake::Activate => {
                let this = self.get_mut();
                for frame in this.frames.iter().skip(usize::from(*state)) {
                    let mut backing = MaybeUninit::uninit();
                    let admitted = match write::Turn::try_prefix(&mut conn, driver, &mut backing) {
                        Ok(mut output) => {
                            assert_eq!(output.get_mut().header().write_slice(frame), Ok(()));
                            *state += 1;
                            drop(write::Turn::finish(output, write::End::Open));
                            Ok(())
                        }
                        Err(cause) => Err(cause),
                    };
                    assert!(admitted.is_ok(), "{admitted:?}");
                    if let Some((admitted, _)) = this.early {
                        admitted.hit();
                    }
                }
            }
            events::Wake::Sent if usize::from(*state) == self.frames.len() => {
                conn.close_after(Stated::Handler);
            }
            events::Wake::Eof(end) => {
                if let Some((_, eof)) = self.early {
                    assert!(matches!(end, End::Read));
                    eof.hit();
                }
            }
            _ => {}
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for App<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut u8, end: events::End<'_, 'd, ID>) {
        observe_end(end, self.gate, None);
    }
}
