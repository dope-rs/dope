use o3::buffer::storage;
use dope_manifold::network::conn::egress::exec::Fallible;
use std::{cell::Cell, convert, net::SocketAddr, pin::Pin, rc::Rc, task};

use dope_core::{
    driver::{
        self,
        route::{self, table::conn::Capacity},
        settings::{
            self,
            claim::{Claim, Needs},
            demands::{Accept, Files, slots::Slots},
            errors,
        },
    },
    executor::task::{Fiber, context::PollCall},
    io::socket::{Backlog, option},
    driver::Seed,
};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{
        env::quota::{self, Policy},
        receive,
        receive::Outcome,
    },
    network::listener::{
        config, conn,
        handler::{Application, failures},
    },
    timing::Throughput,
};
use dope_net::tcp;
use dope_net::tcp::Tcp;
use dope_test::harness::{
    peer::{self, Peer},
    signals::Gate,
};
use o3::buffer::{bytes::TryRetain, resident};

#[derive(Default)]
pub struct Trace {
    pub(crate) accepted: Cell<usize>,
    pub(crate) closed: Gate,
    pub(crate) received: Gate,
}

pub struct App<F> {
    pub(crate) trace: Rc<Trace>,
    pub(crate) gate: Gate,
    pub(crate) observe: F,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Pair<A, B> {
    #[pin]
    #[app]
    pub first: A,
    #[pin]
    #[app]
    pub second: B,
}

pub enum Event<'a, 'd, ID: route::Identity> {
    Accept(&'a Connection<'d, ID>),
    Close(&'a Connection<'d, ID>, conn::Id<'d, ID>),
}

pub enum Connection<'d, ID: route::Identity> {
    Opening,
    Accepted(conn::Id<'d, ID>),
}

pub fn check<ID: route::Identity>(event: Event<'_, '_, ID>) {
    match event {
        Event::Accept(state) => assert!(matches!(state, Connection::Opening)),
        Event::Close(state, key) => {
            assert!(matches!(state, Connection::Accepted(id) if *id == key));
            assert_eq!(key.index().into_usize(), 0);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, F: for<'a, 'b> Fn(Event<'a, 'b, ID>)> Application<'w, 'd, ID>
    for App<F>
{
    type Build = convert::Infallible;
    type Conn = Connection<'d, ID>;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(Connection::Opening)
    }

    fn accept(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> Outcome {
        (self.observe)(Event::Accept(state));
        *state = Connection::Accepted(conn.id());
        let this = self.as_ref().get_ref();
        this.trace.accepted.set(this.trace.accepted.get() + 1);
        this.gate.hit();
        Outcome::Continue
    }

    fn close(self: Pin<&mut Self>, state: &mut Self::Conn, id: conn::Id<'d, ID>) {
        (self.observe)(Event::Close(state, id));
        self.as_ref().get_ref().trace.closed.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        match state {
            Connection::Opening => Outcome::CloseAfter,
            Connection::Accepted(id) => {
                assert!(*id == conn.id());
                self.as_ref().get_ref().trace.received.hit();
                Outcome::Continue
            }
        }
    }
}

impl One {
    pub fn config() -> config::Prepared<Tcp> {
        config::Prepared {
            connections: Capacity::fixed::<1>(),
            direct_flights: config::Flights::Minimum,
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            backlog: Backlog::fixed::<1>(),
            stream: tcp::StreamConfig {
                no_delay: Some(option::Switch::On),
                ..Default::default()
            },
            per_ip: Some(quota::PerIp::UNLIMITED),
            transport: Default::default(),
            egress: Default::default(),
        }
    }
}

impl One {
    pub fn driver() -> Result<settings::Config, errors::Claim> {
        let claim = Claim::new(settings::Routes::singleton::<route::KeyTag<0>>())
            .files(Files::accept(Accept::from(Slots::fixed::<1>())));
        Needs::new().include(claim)?.resolve::<Throughput>()
    }
}

pub trait Connect {
    fn connect_n(&self, n: usize) -> Result<Vec<peer::Stream<'static>>, peer::Error>;
}
impl Connect for SocketAddr {
    fn connect_n(&self, n: usize) -> Result<Vec<peer::Stream<'static>>, peer::Error> {
        (0..n).map(|_| Peer::at(*self).try_connect()).collect()
    }
}

pub struct Turns(pub(crate) u32);

pub struct One;

impl Policy for One {
    const PER_IP: quota::PerIp = quota::PerIp::fixed::<1>();
}

impl<'d> Fiber<'d> for Turns {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<()> {
        let (mut self_, cx) = call.into_parts();
        if self_.0 == 0 {
            return task::Poll::Ready(());
        }
        self_.0 -= 1;
        cx.wake();
        task::Poll::Pending
    }
}

pub struct Active {
    pub(crate) hits: Rc<Cell<usize>>,
    pub(crate) gate: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Active {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> Outcome {
        conn.control().wake_target().wake();
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'e, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) {
        let this = self.as_ref().get_ref();
        this.hits.set(this.hits.get() + 1);
        this.gate.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
    }
}
