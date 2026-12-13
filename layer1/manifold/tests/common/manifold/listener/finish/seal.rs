use crate::common::manifold::listener::try_reply;
use dope_core::dope_sys::io::reactor::event::Report;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::storage;
use std::{convert::Infallible, io, net, ops::ControlFlow, pin::Pin, task::Poll, time::Duration};

use dope_core::executor::{drain, root};
use dope_core::{
    control,
    driver::{self, route::KeyTag, schedule, schedule::ready},
    driver::{Seed, life::Lifecycle},
};
use dope_manifold::network::conn::slot::types::CloseGate;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{
        self, conn,
        conn::write::{self, error::Admission},
        handler::{self, events, failures},
        topology,
    },
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::harness::observe::Trace;
use o3::{
    base::{Either, cell::region},
    buffer::{bytes::TryRetain, resident, write::consume},
    depot::capacity,
};

use crate::common::Reported;

enum Phase {
    Open,
    Sealing,
    Sealed,
}

pub struct App<'a, 'd> {
    phase: Phase,
    wake: Option<ready::Target<'d>>,
    writes: &'a Trace<Result<(), Either<Admission, consume::Error>>, 3>,
}

impl<'a> App<'a, '_> {
    pub fn new(writes: &'a Trace<Result<(), Either<Admission, consume::Error>>, 3>) -> Self {
        Self {
            phase: Phase::Open,
            wake: None,
            writes,
        }
    }
}

impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<0>> for App<'_, 'd> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Identity;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<bool, Infallible> {
        Ok(false)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: crate::common::Context<'_, 'w, 'd, KeyTag<0>, Self>,
    ) -> receive::Outcome {
        let this = self.get_mut();
        assert!(this.wake.replace(conn.control().wake_target()).is_none());
        receive::Outcome::Continue
    }

    fn seal(self: Pin<&mut Self>) -> Pin<&mut Self> {
        let this = self.get_mut();
        this.phase = Phase::Sealing;
        if let Some(wake) = this.wake {
            wake.wake();
        }
        Pin::new(this)
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &bool,
        _: conn::Ref<'_, 'w, 'd, KeyTag<0>, Identity>,
    ) -> CloseGate {
        assert!(!matches!(self.phase, Phase::Open));
        if *state {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: crate::common::Context<'_, 'w, 'd, KeyTag<0>, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        let byte = match self.phase {
            Phase::Open => b'a',
            Phase::Sealed => b'b',
            Phase::Sealing => return receive::Outcome::Failed(receive::Failure::Contract),
        };
        assert_eq!(chunk.as_ref(), [byte]);
        *state = byte == b'b';
        self.writes
            .record(try_reply(&mut conn, driver, &[byte], write::End::Open));
        receive::Outcome::Continue
    }
}

impl<'w, 'd: 'w> events::Activity<'w, 'd, KeyTag<0>, Self> for App<'_, 'd> {
    fn wake(
        self: Pin<&mut Self>,
        _: &mut bool,
        mut conn: crate::common::Context<'_, 'w, 'd, KeyTag<0>, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            let this = self.get_mut();
            if matches!(this.phase, Phase::Sealing) {
                this.phase = Phase::Sealed;
                this.writes
                    .record(try_reply(&mut conn, driver, b"s", write::End::Open));
            }
        }
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Host<'watch, 'd: 'watch> {
    #[dispatcher(state)]
    pub addr: &'watch net::SocketAddr,
    #[dispatcher(state)]
    pub queued: &'watch mut Option<[io::Result<net::TcpStream>; 2]>,
    #[pin]
    #[app(control)]
    pub listener: listener::Listener<
        'watch,
        'd,
        'd,
        topology::Bundle<KeyTag<0>, App<'watch, 'd>, Bundle<Tcp, Identity, Throughput>>,
    >,
}

impl<'d> drain::Drain<'d> for Host<'_, 'd> {
    fn begin(
        this: control::Installed<'_, 'd, Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        let mut host = this.view();
        let timeout = Duration::from_secs(2);
        let before = net::TcpStream::connect_timeout(host.addr, timeout);
        host.listener.seal(driver);
        **host.queued = Some([before, net::TcpStream::connect_timeout(host.addr, timeout)]);
    }

    fn progress(
        self: Pin<&Self>,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state
            && self.listener.len() != capacity::Count::EMPTY
        {
            waits.event(region.proof());
        }
        ControlFlow::Continue(())
    }

    fn force(
        this: control::Installed<'_, 'd, Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        this.view().listener.shutdown(turn, driver);
    }
}

pub struct Idle;

impl<'d> root::Root<'d> for Idle {
    type Output = Infallible;

    fn poll(_: root::Context<'_, 'd, Self>) -> Poll<Infallible> {
        Poll::Pending
    }
}
