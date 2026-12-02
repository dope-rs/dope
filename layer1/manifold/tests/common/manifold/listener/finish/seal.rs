use o3::buffer::storage;
use dope_manifold::network::connection::egress::exec::Fallible;
use o3::buffer::write::Sink as _;
use std::{convert::Infallible, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{self, route::KeyTag, schedule, schedule::ready},
    random::Seed,
};
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{
        self, conn,
        conn::write,
        handler::{self, failures},
    },
    timing::Throughput,
};
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_core::executor;
use o3::{
    base::cell::region,
    buffer::{bytes::TryRetain, resident},
    depot::capacity,
};

#[derive(Default)]
enum Phase {
    #[default]
    Open,
    Sealing,
    Sealed,
}

#[derive(Default)]
pub struct App<'d> {
    phase: Phase,
    wake: Option<ready::Target<'d>>,
}

impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<0>> for App<'d> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<bool, Infallible> {
        Ok(false)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Infallible) {
        match cause {}
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: conn::Ctx<'_, 'w, 'd, KeyTag<0>, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> receive::Outcome {
        let this = self.get_mut();
        assert!(this.wake.replace(conn.wake_target()).is_none());
        receive::Outcome::Continue
    }

    fn seal(self: Pin<&mut Self>) -> Pin<&mut Self> {
        let this = self.get_mut();
        this.phase = Phase::Sealing;
        this.wake.expect("accepted connection").wake();
        Pin::new(this)
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        _: &mut bool,
        mut conn: conn::Ctx<'e, 'w, 'd, KeyTag<0>, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        if matches!(this.phase, Phase::Sealing) {
            this.phase = Phase::Sealed;
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let mut output = conn
                .try_prefix(driver, &mut output_slot)
                .expect("prefix admission");
            output.get_mut().header().write_byte(b's').unwrap();
            write::Output::finish(output, write::End::Open);
        }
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
        mut conn: conn::Ctx<'_, 'w, 'd, KeyTag<0>, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where 'w: 'call {
        let byte = match self.phase {
            Phase::Open => Some(b'a'),
            Phase::Sealed => Some(b'b'),
            Phase::Sealing => None,
        }
        .expect("input before seal notice");
        assert_eq!(chunk.as_ref(), [byte]);
        *state = byte == b'b';
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let mut output = conn
            .try_prefix(driver, &mut output_slot)
            .expect("prefix admission");
        output.get_mut().header().write_byte(byte).unwrap();
        write::Output::finish(output, write::End::Open);
        receive::Outcome::Continue
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Host<'watch, 'd: 'watch> {
    #[pin]
    #[app]
    pub listener:
        listener::Listener<'watch, 'd, 'd, KeyTag<0>, App<'d>, Bundle<Tcp, Identity, Throughput>>,
}

// SAFETY: sealing preserves the installed listener and every admitted connection
// through the generated native shutdown and finish traversals.
unsafe impl<'watch, 'd> executor::raw::Drain<'d> for Host<'watch, 'd> {
    fn begin(
        self: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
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

    fn force(self: Pin<&mut Self>, _: schedule::Turn<'_, 'd>, _: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>) {}
}
