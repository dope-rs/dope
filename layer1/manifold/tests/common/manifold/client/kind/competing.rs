use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule},
    io::socket,
};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt, close, conn,
    session::{
        self, Output, Parser, Resume, Retirement, Scheduling, Session, Target,
        app::{drain::Ready, request::Source},
        codec::{self, Finish, Step},
        response::{self, work},
        turns,
    },
};
use dope_manifold::client::open as opening;
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    base::cell::region,
    buffer::{self, hold, resident},
};

use crate::common::scenario::case::Value;
use crate::common::manifold::client::switch::terminal::plaintext::{Decode, Event};

pub struct Competing {
    pub(crate) left: Rc<Cell<usize>>,
    pub(crate) at_resume: Rc<Cell<usize>>,
    pub(crate) resumed: Gate,
    pub(crate) drained: Gate,
    pub(crate) errors: Rc<Trace<Event, 8>>,
}

impl<'d> Session<'d> for Value<Competing> {
    type Codec = Decode;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = &'static [u8];

    fn codec(&self) -> &Decode {
        &Decode
    }
}

impl<'d> Parser<'d> for Value<Competing> {
    type Response = response::Resume<(), ()>;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        ctx: &mut turns::Context<'_, 'd, (), Self::Send>,
    ) -> Step<response::Delivery<()>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            match Decode::select(source) {
                Ok(Some((_, input))) => Step::item(input, response::Delivery::Prepared(())),
                Ok(None) => Step::wait(source, limit, Some(2)),
                Err(cause) => {
                    self.errors.record(Event::Decode(cause));
                    ctx.request(close::Directive::cut_final(close::Reason::Protocol));
                    Step::rejected(response::Delivery::Committed)
                }
            }
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, (), Self::Send>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            Ok(Finish::Empty)
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl<'d> Resume<'d, (), ()> for Value<Competing> {
    fn commit<A: work::Admission>(
        &mut self,
        _: response::Committed<()>,
        _: &mut A,
        ctx: &mut turns::Context<'_, 'd, (), Self::Send>,
    ) -> response::Settlement<()> {
        self.left.set(3 * schedule::LIMIT);
        ctx.wake_target().wake();
        response::Settlement::Yield(())
    }

    fn settle<A: work::Admission>(
        &mut self,
        _: response::Item<()>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, (), Self::Send>,
    ) -> response::Settlement<()> {
        self.at_resume.set(self.left.get());
        self.resumed.hit();
        response::Settlement::Ready
    }
}

impl<'d> Source<'d> for Value<Competing> {
    fn drain<'w, 'turn, W: wire::Spec + 'd>(
        &self,
        turn: &mut request::Turn<
            'turn,
            'd,
            session::Connection<'w, 'd, KeyTag<0>, Self, W>,
            Self::Send,
        >,
    ) where
        'd: 'w,
    {
        let before = self.left.get();
        let (mut requests, _) = turn.requests();
        while let Some(left) = self.left.get().checked_sub(1) {
            let value = egress::NonEmpty::try_new(&b"x"[..]).ok().expect("nonempty request");
            match requests.admit(value) {
                Ok(request::Admission::Ready(ready)) => {
                    self.left.set(left);
                    ready.push();
                }
                Err(_) | Ok(request::Admission::Saturated(_)) => break,
                Ok(request::Admission::Rejected(rejected)) => {
                    Err::<(), _>(rejected.into_parts().1).expect("request admission");
                }
            }
        }
        if before != 0 && self.left.get() == 0 {
            self.drained.hit();
        }
    }
}

impl<'d> Output<'d> for Value<Competing> {}
impl<'d> Scheduling<'d> for Value<Competing> {}
impl<'d> Target<'d, KeyTag<0>, 1> for Value<Competing> {}

impl<'d> session::Connected<'d> for Value<Competing> {
    type Activation = Automatic;
    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, (), Self::Send>,
    ) {
    }
}

impl<'d> session::Failed<'d> for Value<Competing> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Event::Connect(cause));
    }
}

impl<'d> session::Exhausted<'d> for Value<Competing> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.errors.record(Event::Exhausted(cause));
    }
}

impl<'d> Retirement<'d> for Value<Competing> {
    type Drain = Ready;
    fn io_fail(&mut self, cause: dope_core::Errno, _: &mut turns::Context<'_, 'd, (), Self::Send>) {
        self.errors.record(Event::Receive(cause));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, (), KeyTag<0>, Self>) {}
}
