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
        handler::{self, Application, failures, retire, send},
    },
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, terminal};
use dope_manifold::network::wire::receive::{batch, mode};
use dope_manifold::network::wire::send::{Context, Plain, Policy, Prepared, Source, Storage, reclaim};
use dope_manifold::network::wire::send::raw::Payload;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::buffer::{bytes::TryRetain, resident, write::Sink as _};
use wire::receive::{eof, reserve};

use crate::common::{Buffer, contract::batch::Pair, manifold::listener::finish::close::buffer};

pub const OUTPUT: &[u8] = b"<<CONTROL>>";

pub struct Control {
    pub(crate) pending: Pending,
}

impl Control {
    fn flush<'a>(
        &mut self,
        mut send: Storage<'a, Buffer<64>>,
    ) -> Prepared<'a, reclaim::OnSubmit, Plain<'a>> {
        if let Pending::Output = mem::take(&mut self.pending) {
            send.bytes.write_slice(OUTPUT).expect("wire control bytes");
        }
        send.buffered()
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
        end: terminal::Both<'_, terminal::Error<'w, Control>>,
    ) -> terminal::Processed<batch::Produced<'id, Self::Batch<'input>>>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        wire.pending = Pending::Output;
        let bytes = &*bytes;
        let (left, right) = bytes.split_at(bytes.len() / 2);
        end.output(capacity.produce(Chunks {
            items: [left, right],
        }))
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Transaction<'a, 'w, ID, Control>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, terminal::Error<'w, Control>>,
    ) -> terminal::Processed<Option<Self::Cursor<'w, 'd>>>
    where
        Control: 'w,
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        wire.pending = Pending::Output;
        end.output(Some(bytes.into_shared()))
    }
}

pub struct Send;

impl Policy<Control> for Send {
    type Reclaim = reclaim::OnSubmit;

    fn prepare<'a, 'd, ID: Identity + 'd, I: Source<'a>>(
        context: Context<'a, 'd, ID, Control, Storage<'a, Buffer<64>>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, Control>>,
    ) -> terminal::Processed<Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        Control: 'd,
        'd: 'a,
    {
        end.output(buffer::prepare(context.into_state(), plain))
    }

    fn flush<'a, 'd, ID: Identity + 'd>(
        context: Context<'a, 'd, ID, Control, Storage<'a, Buffer<64>>>,
        end: terminal::Send<'_, terminal::Error<'d, Control>>,
    ) -> terminal::Processed<Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        Control: 'd,
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        end.output(wire.flush(send))
    }

    fn drain<'a, 'd, ID: Identity + 'd>(
        context: Context<'a, 'd, ID, Control, Storage<'a, Buffer<64>>>,
        _: Option<terminal::Drain<'_, 'd, Control>>,
    ) -> Prepared<'a, Self::Reclaim, impl Payload<'a>>
    where
        Control: 'd,
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        wire.flush(send)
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

impl<'d, ID: Identity> Application<'d, ID> for App {
    type Conn = State<'d>;
    type Build = convert::Infallible;
    type Wire = Control;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type Input = Borrowed;
    type Send = send::Run;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn close<'e>(
        self: Pin<&mut Self>,
        conn: conn::Ctx<'e, '_, '_, '_, '_, 'd, ID, Control, State<'d>>,
    ) {
        let this = self.get_mut();
        assert!(matches!(conn.state(), State::Seen(_)));
        this.close.hit();
    }
}

impl<'d, ID: Identity> handler::Borrowed<'d, ID> for App {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        mut conn: conn::Ctx<'_, '_, '_, '_, '_, 'd, ID, Control, State<'d>>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        *conn.state_mut() = State::Seen(driver.driver_ref().clock().now());
        for &byte in chunk.as_ref() {
            self.received.record(byte);
        }
        Outcome::Continue
    }
}

impl<'d, ID: Identity> send::Drive<'d, ID> for App {
    fn send(
        self: Pin<&mut Self>,
        mut conn: conn::Ctx<'_, '_, '_, '_, '_, 'd, ID, Control, State<'d>>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        assert!(
            matches!(conn.state(), State::Seen(input) if *input <= driver.driver_ref().clock().now())
        );
        conn.close_after();
    }
}
