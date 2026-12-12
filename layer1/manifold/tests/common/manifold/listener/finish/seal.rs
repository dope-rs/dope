use dope_core::dope_sys::io::reactor::event::Report;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::storage;
use o3::buffer::write::Sink as _;
use std::mem::MaybeUninit;
use std::{
    convert::Infallible, io, net::TcpStream, ops::ControlFlow, pin::Pin, task::Poll, time::Duration,
};

use dope_core::executor::{self, root};
use dope_core::{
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

fn write<'w, 'd: 'w>(
    conn: &mut conn::Ctx<
        '_,
        'w,
        'd,
        conn::Bundle<'d, KeyTag<0>, Identity, storage::Shared<resident::State<'d>>>,
    >,
    driver: &mut driver::Local<'d>,
    byte: u8,
) -> Result<(), Either<Admission, consume::Error>> {
    let mut backing = MaybeUninit::uninit();
    let mut output =
        write::raw::Turn::try_prefix(conn, driver, &mut backing).map_err(Either::Left)?;
    output
        .get_mut()
        .header()
        .write_byte(byte)
        .map_err(Either::Right)?;
    drop(write::raw::Turn::finish(output, write::End::Open));
    Ok(())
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
        self.writes.record(write(&mut conn, driver, byte));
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
                this.writes.record(write(&mut conn, driver, b's'));
            }
        }
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Host<'watch, 'd: 'watch> {
    #[dispatcher(state)]
    pub queued: &'watch mut Option<io::Result<(TcpStream, io::Result<()>)>>,
    #[pin]
    #[app]
    pub listener: listener::Listener<
        'watch,
        'd,
        'd,
        KeyTag<0>,
        App<'watch, 'd>,
        Bundle<Tcp, Identity, Throughput>,
    >,
}

// SAFETY: sealing preserves the installed listener and every admitted connection
// through the generated native shutdown and finish traversals.
unsafe impl<'d> executor::raw::Drain<'d> for Host<'_, 'd> {
    fn begin(
        self: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        let host = self.project();
        let timeout = Duration::from_secs(2);
        let queued = TcpStream::connect_timeout(&host.listener.local_addr(), timeout);
        **host.queued = Some(queued.map(|fresh| {
            let ready = fresh.set_read_timeout(Some(timeout));
            (fresh, ready)
        }));
        host.listener.seal(driver);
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
        self: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        executor::raw::App::shutdown(self.project().listener, turn, driver);
    }
}

pub struct Idle;

impl<'d> root::Root<'d> for Idle {
    type Output = Infallible;

    fn poll(_: root::Context<'_, 'd, Self>) -> Poll<Infallible> {
        Poll::Pending
    }
}
