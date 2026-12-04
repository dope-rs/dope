use std::net::IpAddr;
use {
    crate::common::{Buffer, contract::Pair},
    dope_core::{
        driver::{self, Seed, route::Identity, schedule::clock},
        io::transfer,
    },
    dope_manifold::{
        app::receive::{Borrowed, Outcome},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                conn,
                handler::{Application, events, failures},
            },
            wire::{
                self, failure, open,
                receive::{self, mode, publish},
                send::{self, progress, reclaim},
                terminal,
            },
        },
    },
    dope_test::harness::{observe::Trace, signals::Gate},
    o3::buffer::{bytes::TryRetain, resident, storage, write::Sink as _},
    std::{convert, mem, pin::Pin, rc::Rc, task::Poll},
    wire::receive::{eof, reserve},
};

pub const OUTPUT: &[u8] = b"<<CONTROL>>";

pub struct Control {
    pub(crate) pending: Pending,
}

impl Control {
    fn flush(&mut self, store: &mut Buffer<64>) {
        if let Pending::Output = mem::take(&mut self.pending) {
            assert!(store.bytes.write_slice(OUTPUT).is_ok());
        }
    }
}

#[derive(Default)]
pub(crate) enum Pending {
    #[default]
    Clean,
    Output,
}

pub struct Recv;

impl receive::Policy<Control> for Recv {
    type Batch<'a>
        = Pair<&'a [u8]>
    where
        Control: 'a;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        Control: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Control, mode::Disabled>
    where
        Control: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: <Self::Reserve as reserve::Kind<Control>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Control>>,
    ) -> Self::Batch<'input>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        wire.pending = Pending::Output;
        let bytes = &*bytes;
        let (left, right) = bytes.split_at(bytes.len() / 2);
        drop(end);
        Pair::new([left, right])
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: <Self::Reserve as reserve::Kind<Control>>::Transaction<'a, 'w, 'd, ID>,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Control>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a,
    {
        wire.pending = Pending::Output;
        {
            drop(end);
            Some(receive::Chunk::from_raw(bytes.into()))
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Control, ID> for () {
    fn try_open(&mut self) -> Result<Option<(Control, Buffer<64>)>, open::Error<'w, Control>> {
        Ok(Some((
            Control {
                pending: Pending::Clean,
            },
            Buffer::default(),
        )))
    }
}

impl wire::Spec for Control {
    type Connection<'d, ID: Identity + 'd>
        = Self
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = ()
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = ()
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = Buffer<64>
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Control;
    type Receive = Recv;
    type Reclaim = reclaim::OnSubmit;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        store.prepare(input);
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

    fn flush_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        wire.flush(store);
        Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        wire.flush(store);
        Poll::Ready(())
    }
}

#[derive(Debug)]
pub enum State<'d> {
    Fresh,
    Seen(clock::Moment<'d>),
}

pub struct App {
    pub(crate) close: Gate,
    pub(crate) received: Rc<Trace<u8, 16>>,
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for App {
    type Conn = State<'d>;
    type Build = convert::Infallible;
    type Wire = Control;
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
        Ok(State::Fresh)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        _: conn::Ctx<'_, 'w, 'd, ID, Control, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        *state = State::Seen(driver.driver_ref().clock().now());
        for &byte in chunk.as_ref() {
            self.received.record(byte);
        }
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Activity<'w, 'd, ID, Self> for App {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Control,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Sent = reason {
            assert!(
                matches!(state, State::Seen(input) if *input <= driver.driver_ref().clock().now())
            );
            conn.close_after();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for App {
    fn closing(self: Pin<&mut Self>, state: &mut State<'d>, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            let this = self.get_mut();
            assert!(matches!(state, State::Seen(_)));
            this.close.hit();
        }
    }
}
