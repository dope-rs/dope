use dope_core::dope_sys::io::reactor::event::Report;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::storage;
use o3::buffer::write::Sink as _;
use std::net::IpAddr;
use std::{convert::Infallible, mem::MaybeUninit, ops::ControlFlow, pin::Pin};

use dope_core::executor;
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

impl<'a, 'd> App<'a, 'd> {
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
        KeyTag<0>,
        Identity,
        storage::Shared<resident::State<'d>>,
        (),
        Fallible,
    >,
    driver: &mut driver::Local<'d>,
    byte: u8,
) -> Result<(), Either<Admission, consume::Error>> {
    let mut slot = MaybeUninit::uninit();
    let mut output =
        write::raw::Output::try_prefix(conn, driver, &mut slot).map_err(Either::Left)?;
    output
        .get_mut()
        .header()
        .write_byte(byte)
        .map_err(Either::Right)?;
    write::raw::Output::finish(output, write::End::Open);
    Ok(())
}

impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<0>> for App<'_, 'd> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(self: Pin<&Self>, _: &Seed, _: Option<&IpAddr>) -> Result<bool, Infallible> {
        Ok(false)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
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
        if *state {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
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
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            KeyTag<0>,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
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
unsafe impl<'watch, 'd> executor::raw::Drain<'d> for Host<'watch, 'd> {
    fn begin(
        self: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        self.project().listener.seal(driver);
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
