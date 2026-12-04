use std::net::IpAddr;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{self, Outcome, limits::Budget},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                conn,
                handler::{Application, events, failures},
            },
            wire::{Identity, receive::scoped},
        },
    },
    dope_test::harness::{observe::Trace, signals::Gate},
    o3::buffer::{bytes::TryRetain, hold::limits, resident, storage, write::consume::scope},
    std::{convert, pin::Pin, rc::Rc},
};

pub struct App {
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    pub(crate) seen: Rc<Trace<Event, 16>>,
}

#[derive(Debug)]
pub enum Event {
    Chunk(Vec<u8>),
    Consumed,
    Empty,
    Failure(scope::Error),
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for App {
    type Conn = bool;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Scoped;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(false)
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut bool,
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: scoped::Input<'s, 'w, 'd, Identity>,
        _: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.get_mut();
        let Some(head) = chunk.head() else {
            this.seen.record(Event::Empty);
            return Ok(Outcome::CloseAfter);
        };
        this.seen
            .record(Event::Chunk(head.input().as_ref().to_vec()));
        if !*state {
            *state = true;
            return Err(head.defer());
        }
        match head.finish() {
            Ok(input) => input.settle()?,
            Err(cause) => {
                this.seen.record(Event::Failure(cause));
                return Ok(Outcome::CloseAfter);
            }
        }
        this.seen.record(Event::Consumed);
        Ok(Outcome::CloseAfter)
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for App {
    fn closing(self: Pin<&mut Self>, _: &mut bool, end: events::End<'_, 'd, ID>) {
        let gate = match end {
            events::End::Closing(_) => &self.closed,
            events::End::Retired(_) => &self.retired,
        };
        gate.hit();
    }
}
