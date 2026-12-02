use o3::buffer::storage;
use dope_manifold::network::connection::egress::exec::Fallible;
use std::{convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    random::Seed,
};
use dope_manifold::{
    app::receive::{self, Outcome, limits::Budget},
    network::listener::{
        conn,
        handler::{Application, failures},
    },
};
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::receive::scoped;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::buffer::{hold::limits, resident};

pub struct App {
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    pub(crate) seen: Rc<Trace<Event, 16>>,
}

#[derive(Debug)]
pub enum Event {
    Chunk(Vec<u8>),
    Consumed,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for App {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Scoped;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn close(self: Pin<&mut Self>, _: &mut bool,
 _: conn::Id<'d, ID>) {
        self.get_mut().closed.hit();
    }

    fn retired(
        self: Pin<&mut Self>, _: &mut bool,
 _: conn::Retired<'_, 'd, ID>) {
        self.get_mut().retired.hit();
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: o3::buffer::bytes::TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: scoped::Input<'s, 'w, 'd, Identity>,
        _: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where 'w: 's {
        let this = self.get_mut();
        let head = chunk.head().expect("scoped data");
        this.seen.record(Event::Chunk(head.input().as_ref().to_vec()));
        if !*state {
            *state = true;
            return Err(head.defer());
        }
        head.finish().expect("finish replay").settle()?;
        this.seen.record(Event::Consumed);
        Ok(Outcome::CloseAfter)
    }
}
