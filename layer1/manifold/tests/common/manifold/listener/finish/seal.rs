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
        handler::{self, failures, retire, send},
    },
    timing::Throughput,
};
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_runtime::executor;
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

impl<'d> handler::Application<'d, KeyTag<0>> for App<'d> {
    type Conn = bool;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = resident::Shared<'d>;
    type Input = receive::Borrowed;
    type Send = send::Silent;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<bool, Infallible> {
        Ok(false)
    }

    fn build_failed(self: Pin<&mut Self>, cause: Infallible) {
        match cause {}
    }

    fn accept(
        self: Pin<&mut Self>,
        conn: conn::Ctx<'_, '_, '_, '_, '_, 'd, KeyTag<0>, Identity, bool>,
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
        mut conn: conn::Ctx<'e, '_, '_, '_, '_, 'd, KeyTag<0>, Identity, bool>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.get_mut();
        if matches!(this.phase, Phase::Sealing) {
            this.phase = Phase::Sealed;
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let mut output = conn
                .try_prefix(driver, &mut output_slot)
                .expect("prefix admission");
            output.get_mut().parts().1.write_byte(b's').unwrap();
            write::Output::finish(output, write::End::Open).expect("prefix publication");
        }
    }

    fn close_gate(
        self: Pin<&Self>,
        conn: conn::Ref<'_, '_, '_, '_, 'd, KeyTag<0>, Identity, bool>,
    ) -> CloseGate {
        if *conn.state() {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }
}

impl<'d> handler::Borrowed<'d, KeyTag<0>> for App<'d> {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        mut conn: conn::Ctx<'_, '_, '_, '_, '_, 'd, KeyTag<0>, Identity, bool>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> receive::Outcome {
        let byte = match self.phase {
            Phase::Open => Some(b'a'),
            Phase::Sealed => Some(b'b'),
            Phase::Sealing => None,
        }
        .expect("input before seal notice");
        assert_eq!(chunk.as_ref(), [byte]);
        *conn.state_mut() = byte == b'b';
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let mut output = conn
            .try_prefix(driver, &mut output_slot)
            .expect("prefix admission");
        output.get_mut().parts().1.write_byte(byte).unwrap();
        write::Output::finish(output, write::End::Open).expect("prefix publication");
        receive::Outcome::Continue
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, manifold = ::dope_manifold, runtime = ::dope_runtime, driver = 'd)]
pub struct Host<'watch, 'd: 'watch> {
    #[pin]
    #[manifold]
    pub listener:
        listener::Listener<'watch, 'd, 'd, KeyTag<0>, App<'d>, Bundle<Tcp, Identity, Throughput>>,
}

// SAFETY: sealing preserves the installed listener and every admitted connection
// through the generated native shutdown and finish traversals.
unsafe impl<'watch, 'd> executor::raw::Drain<'d> for Host<'watch, 'd> {
    fn begin(
        self: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut driver::Context<'_, 'd>,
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

    fn force(self: Pin<&mut Self>, _: schedule::Turn<'_, 'd>, _: &mut driver::Context<'_, 'd>) {}
}
