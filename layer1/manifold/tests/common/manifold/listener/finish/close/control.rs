use o3::buffer::storage;
use dope_manifold::network::connection::egress::exec::Fallible;
use std::{convert, mem, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route::Identity, schedule::clock},
    io::recv,
    random::Seed,
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::mode;
use dope_manifold::network::wire::send::reclaim;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::{
    app::receive::{Borrowed, Outcome},
    network::listener::{
        conn,
        handler::{Application, failures},
    },
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::buffer::{bytes::TryRetain, resident, write::Sink as _};
use wire::receive::{eof, reserve};

use crate::common::{Buffer, contract::batch::Pair, manifold::listener::finish::close::buffer};

pub const OUTPUT: &[u8] = b"<<CONTROL>>";

pub struct Control {
    pub(crate) pending: Pending,
}

impl Control {
    fn flush(&mut self, store: &mut Buffer<64>) {
        if let Pending::Output = mem::take(&mut self.pending) {
            store.bytes.write_slice(OUTPUT).expect("wire control bytes");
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
        = recv::Shared<'d>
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
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Control>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Control>>,
    ) -> Self::Batch<'input>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        wire.pending = Pending::Output;
        let bytes = &*bytes;
        let (left, right) = bytes.split_at(bytes.len() / 2);
        drop(end);
        Pair::new([left, right])
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Control>>::Transaction<'a, 'w, 'd, ID>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Control>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        wire.pending = Pending::Output;
        {
            drop(end);
            Some(receive::Chunk::from_raw(bytes.into_shared()))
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
        input: &mut send::progress::Input<'input, I>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        buffer::prepare(store, input);
        std::task::Poll::Ready(Ok(()))
    }

    fn after_send<'w, ID: Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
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
        sent: dope_core::io::transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (std::task::Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        (std::task::Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        wire.flush(store);
        std::task::Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> std::task::Poll<()>
    where
        Self: 'w,
    {
        wire.flush(store);
        std::task::Poll::Ready(())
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
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;
    const NOTIFY: bool = true;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn close(self: Pin<&mut Self>, state: &mut State<'d>, _: conn::Id<'d, ID>) {
        let this = self.get_mut();
        assert!(matches!(state, State::Seen(_)));
        this.close.hit();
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

    fn send(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Control, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        assert!(matches!(state, State::Seen(input) if *input <= driver.driver_ref().clock().now()));
        conn.close_after();
    }
}
