use dope_core::{
    driver::{self, route},
    random::Seed,
};
use dope_manifold::{
    app::receive,
    network::listener::handler::{retire, send},
};

pub mod apps;

use std::{convert, pin::Pin, rc::Rc};

use dope_manifold::{
    app::receive::{Failure, Outcome},
    network::listener::{conn, handler},
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::Identity;
use dope_test::{
    alloc::Tracker,
    harness::{
        observe::Trace,
        signals::{Gate, Progress as _},
    },
};
use handler::failures;
use o3::buffer::bytes::TryRetain;

use crate::common::manifold::listener::pipeline::prefix::Admission;

pub const RESPONSE: &[u8] = b"associated-egress";

pub struct Release {
    bytes: &'static [u8],
    gate: Gate,
}
impl AsRef<[u8]> for Release {
    fn as_ref(&self) -> &[u8] { self.bytes }
}
impl o3::buffer::Residency for Release {
    fn resident(&self) -> usize { 0 }
}
unsafe impl<'d> dope_net::link::egress::data::raw::Contiguous<'d> for Release {}

impl Drop for Release {
    fn drop(&mut self) {
        self.gate.hit();
    }
}

pub struct App {
    pub(crate) response: &'static [u8],
    pub(crate) admitted: Gate,
    pub(crate) closed: Gate,
    pub(crate) released: Gate,
    pub(crate) returned: Gate,
    pub(crate) retired: Gate,
    pub(crate) abort: bool,
    pub(crate) events: Rc<Trace<Event, 16>>,
}

pub enum Event {
    Chunk(usize, Vec<u8>),
    Invalid(dope_net::link::egress::load::Error),
    Admitted(Admission, (usize, usize), usize, usize),
    Released(usize, Vec<u8>, u32, handler::Disposition),
    Retired(usize, u32, u32),
}

pub struct Retirement;

impl<'d, ID: route::Identity> handler::Application<'d, ID> for App {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Retirement = Retirement;
    type Egress = Release;
    type EgressTag = ();
    type EgressMode = egress::exec::Fallible;
    type Input = receive::Borrowed;
    type Send = send::Silent;

    fn released(
        self: Pin<&mut Self>,
        conn: conn::Id<'d, ID>,
        egress: o3::mem::slot::Occupied<'_, Self::Egress>,
        _: (),
        cause: handler::Disposition,
    ) {
        let body = &*egress;
        let this = self.get_mut();
        this.events.record(Event::Released(
            conn.index().into_usize(),
            body.as_ref().to_vec(),
            body.gate.hits(),
            cause,
        ));
        this.returned.hit();
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Id<'d, ID>,
    ) {
        self.get_mut().closed.hit();
    }
}

impl<'d, ID: route::Identity> retire::Policy<'d, App, ID> for Retirement {
    fn select() -> Option<Self> {
        Some(Self)
    }

    fn retire(
        self,
        app: Pin<&mut App>,
        _: &mut (),
        conn: conn::Retired<'_, 'd, ID>,
    ) {
        let this = app.get_mut();
        this.events.record(Event::Retired(
            conn.id().index().into_usize(),
            this.released.hits(),
            this.returned.hits(),
        ));
        this.retired.hit();
    }
}

impl<'d, ID: route::Identity> handler::Borrowed<'d, ID> for App {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, '_, 'd, ID, Identity, Self::Egress, (), egress::exec::Fallible>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        self.events.record(Event::Chunk(
            conn.id().index().into_usize(),
            chunk.as_ref().to_vec(),
        ));
        let released = self.as_ref().get_ref().released.clone();
        let abort = self.as_ref().get_ref().abort;
        if !abort {
            conn.close_after();
        }
        let payload = Release { bytes: self.response, gate: released };
        let before = conn.work().remaining();
        let payload = match egress::NonEmpty::try_new(payload) {
            Ok(payload) => payload,
            Err(error) => {
                self.events.record(Event::Invalid(error.into_parts().1));
                return Outcome::Failed(Failure::Contract);
            }
        };
        let mut place = std::mem::MaybeUninit::uninit();
        let payload = o3::mem::slot::Vacant::new(&mut place).insert((payload, ()));
        let (admitted, alloc) = Tracker::usage(|| conn.admit(payload, driver));
        self.events.record(Event::Admitted(
            admitted.into(),
            alloc,
            before,
            conn.work().remaining(),
        ));
        self.admitted.hit();
        if abort {
            Outcome::Failed(Failure::Contract)
        } else {
            Outcome::Continue
        }
    }
}
