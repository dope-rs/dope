use dope_core::{dope_sys::io::socket::addr, io::socket::Unix};
use std::marker::PhantomData;
use {
    dope_core::{
        driver::{
            self, Seed,
            route::{self, table::conn::Capacity},
            settings::{
                self,
                claim::{Claim, Needs},
                demands::{Accept, Files, slots::Slots},
                errors,
            },
        },
        executor::root,
        io::socket::{Backlog, option},
    },
    dope_manifold::{
        app::{
            env::quota::{self, Policy},
            receive::{self, Outcome},
        },
        network::{
            conn::egress::exec::Fallible,
            listener::{
                config, conn,
                handler::{Application, Demand, events, failures},
                native,
            },
            wire::Identity,
        },
        timing::Throughput,
    },
    dope_net::tcp::{self, Tcp},
    dope_test::harness::{
        peer::{self, Peer},
        signals::Gate,
    },
    o3::buffer::{bytes::TryRetain, resident, storage},
    std::{cell::Cell, convert, net::SocketAddr, pin::Pin, rc::Rc, task},
};

#[derive(Default)]
pub struct Trace {
    pub(crate) accepted: Cell<usize>,
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    pub(crate) received: Gate,
}

pub struct App<const SLOT_ZERO: bool> {
    pub(crate) trace: Rc<Trace>,
    pub(crate) gate: Gate,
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

pub enum Connection<'d, ID: route::Identity> {
    Opening,
    Accepted(conn::Id<'d, ID>),
}

impl<'w, 'd: 'w, ID: route::Identity, const SLOT_ZERO: bool> Application<'w, 'd, ID>
    for App<SLOT_ZERO>
{
    type Build = convert::Infallible;
    type Conn = Connection<'d, ID>;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(Connection::Opening)
    }

    fn accept(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        assert!(matches!(state, Connection::Opening));
        *state = Connection::Accepted(conn.id());
        let this = self.as_ref().get_ref();
        this.trace.accepted.set(this.trace.accepted.get() + 1);
        this.gate.hit();
        Outcome::Continue
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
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

impl<'w, 'd: 'w, ID: route::Identity, const SLOT_ZERO: bool> events::Closing<'w, 'd, ID, Self>
    for App<SLOT_ZERO>
{
    fn closing(self: Pin<&mut Self>, state: &mut Connection<'d, ID>, end: events::End<'_, 'd, ID>) {
        let trace = &self.as_ref().get_ref().trace;
        match end {
            events::End::Closing { id, .. } => {
                assert!(matches!(state, Connection::Accepted(key) if *key == id));
                if SLOT_ZERO {
                    assert_eq!(id.index().into_usize(), 0);
                }
                trace.closed.hit();
            }
            events::End::Retired(_) => trace.retired.hit(),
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
    fn connect_n<'a>(&self, n: usize) -> Result<Vec<peer::Stream<'a>>, peer::Error>;
}
impl Connect for SocketAddr {
    fn connect_n<'a>(&self, n: usize) -> Result<Vec<peer::Stream<'a>>, peer::Error> {
        (0..n).map(|_| Peer::at(*self).try_connect()).collect()
    }
}

pub struct Turns(pub(crate) u32);

pub struct One;

impl Policy for One {
    const PER_IP: quota::PerIp = quota::PerIp::fixed::<1>();
}

impl<'d> root::Root<'d> for Turns {
    const ADMITTED: bool = true;
    type Output = ();

    fn poll(call: root::Context<'_, 'd, Self>) -> task::Poll<()> {
        let (mut self_, cx, _, _) = call.into_parts();
        if self_.0 == 0 {
            return task::Poll::Ready(());
        }
        self_.0 -= 1;
        cx.wake();
        task::Poll::Pending
    }
}

pub trait Refusal {
    fn is_declined(&self) -> bool;
}

impl Refusal for peer::Stream<'_> {
    fn is_declined(&self) -> bool {
        match self.read(&mut [0]) {
            Err(peer::Error::Syscall(error)) if error.is_block() || error.is_intr() => false,
            result => {
                assert_eq!(result, Ok(0), "excess peer must close without a reply");
                true
            }
        }
    }
}

pub trait Expected {
    type Peer: Demand;
    fn matches(self, actual: <Self::Peer as Demand>::Input<'_>) -> bool;
}

impl Expected for SocketAddr {
    type Peer = SocketAddr;

    fn matches(self, actual: &SocketAddr) -> bool {
        self == *actual
    }
}

impl Expected for addr::Peer<'_> {
    type Peer = Unix;

    fn matches(self, actual: addr::Peer<'_>) -> bool {
        self == actual
    }
}

pub struct Active<'a, N, P> {
    pub(crate) _native: PhantomData<N>,
    pub(crate) gate: Gate,
    pub(crate) peer: &'a Cell<Option<P>>,
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy, P: Expected> Application<'w, 'd, ID>
    for Active<'_, N, P>
{
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type Native = N;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = P::Peer;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        peer: <P::Peer as Demand>::Input<'_>,
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        assert!(self.peer.take().is_some_and(|want| want.matches(peer)));
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        super::awaken(conn.control().wake_target())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy, P: Expected>
    events::Activity<'w, 'd, ID, Self> for Active<'_, N, P>
{
    fn wake(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            self.gate.hit();
        }
    }
}
