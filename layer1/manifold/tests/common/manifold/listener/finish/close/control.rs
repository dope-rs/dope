use dope_manifold::network::connection::egress::exec::Fallible;
use std::{convert, mem, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route::Identity, schedule::clock},
    io::recv,
    random::Seed,
};
use dope_manifold::{
    app::receive::{Borrowed, Outcome},
    network::listener::{
        conn,
        handler::{Application, failures},
    },
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::{batch, mode};
use dope_manifold::network::wire::send::reclaim;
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

pub struct Chunks<'input> {
    pub(crate) items: [&'input [u8]; 2],
}

// SAFETY: this policy's Pair batch requires a minimum capacity of two.
// Chunks owns exactly two items and preserves that count when constructing Pair.
unsafe impl<'input> receive::raw::Producer<'input, Control> for Chunks<'input> {
    fn produce(self, _: &batch::Capacity<'_, Control>) -> Pair<&'input [u8]> {
        Pair::new(self.items)
    }
}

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
    type Eof = eof::Clean;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'id, 'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Control>,
        bytes: &'input mut [u8],
        capacity: batch::Grant<'id, 'd, Control>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Control>>,
    ) -> batch::Produced<'id, 'd, Self::Batch<'input>>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        wire.pending = Pending::Output;
        let bytes = &*bytes;
        let (left, right) = bytes.split_at(bytes.len() / 2);
        {
            drop(end);
            capacity.produce(Chunks {
                items: [left, right],
            })
        }
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Control>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Control>>,
    ) -> Option<Self::Cursor<'w, 'd>>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        wire.pending = Pending::Output;
        {
            drop(end);
            Some(bytes.into_shared())
        }
    }
}

pub struct Send;

impl send::Policy<Control> for Send {
    type Reclaim = reclaim::OnSubmit;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Control>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Control>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Control: 'w,
    {
        let mut input = send::progress::Input::new(plain);
        buffer::prepare(ready.parts().1, &mut input);
        ready.submit_transformed::<_, false>(input)
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Control>,
        sent: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Control>>,
    ) -> (send::Progress, send::Availability)
    where
        Control: 'w,
    {
        ready.completed(sent);
        (
            ready.submit_buffered::<false>(),
            send::Availability::Unchanged,
        )
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Control>,
        sent: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Control>>,
    ) -> (send::Progress, send::Availability)
    where
        Control: 'w,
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
        mut ready: send::Ready<'a, 'w, 'd, ID, Control>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Control>>,
    ) -> send::Progress
    where
        Control: 'w,
    {
        let (wire, store) = ready.parts();
        wire.flush(store);
        ready.submit_buffered::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Control>,
        _: Option<terminal::Drain<'_, 'w, Control>>,
    ) -> send::Progress
    where
        Control: 'w,
    {
        let (wire, store) = ready.parts();
        wire.flush(store);
        ready.submit_buffered::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, Control>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Control>>,
    ) -> send::Progress
    where
        Control: 'w,
    {
        ready.idle::<false>()
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Control, ID> for () {
    fn try_open(&mut self) -> Result<Option<(Control, Buffer<64>)>, open::Error<'w, Control>> {
        Ok(Some((Control { pending: Pending::Clean }, Buffer::default())))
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
    type Send = Send;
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
    type Egress = resident::Shared<'d>;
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

    fn close(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        _: conn::Id<'d, ID>,
    ) {
        let this = self.get_mut();
        assert!(matches!(state, State::Seen(_)));
        this.close.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        _: conn::Ctx<'_, 'w, 'd, ID, Control, resident::Shared<'d>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        *state = State::Seen(driver.driver_ref().clock().now());
        for &byte in chunk.as_ref() {
            self.received.record(byte);
        }
        Outcome::Continue
    }

    fn send(
        self: Pin<&mut Self>,
        state: &mut State<'d>,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Control, resident::Shared<'d>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        assert!(
            matches!(state, State::Seen(input) if *input <= driver.driver_ref().clock().now())
        );
        conn.close_after();
    }
}
