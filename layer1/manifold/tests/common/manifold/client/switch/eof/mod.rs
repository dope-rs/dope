use std::{cell::Cell, ops::ControlFlow, rc::Rc};

use dope_core::{
    driver::{
        route::KeyTag,
        schedule::{self, clock, ready},
    },
    io::socket,
};
use dope_manifold::{
    app::Park,
    client::{
        app::{self, admit::Registered, connect::Full, failure::Observed, request},
        attempt, close, conn,
        session::{
            self, Output, Parser, Resume, Retirement, Scheduling, Session, Target,
            app::{admit, drain::Ready},
            codec,
            response::{self, work},
            turns,
        },
    },
};
use dope_manifold::network::connection::egress;
use dope_test::harness::signals::{self, Progress as _};
use o3::base::cell::region;
use o3::buffer;
use o3::buffer::{hold, resident};
use o3::buffer::storage::Shared;

use crate::common::manifold::client::{
    Report,
    error::{self, Error::Switch},
    switch::Error,
};
use crate::common::scenario::case::Value;

pub mod decode;
use decode::{Decode, Head};

pub struct Pending;

pub struct Stages {
    pub(crate) blocked: signals::Gate,
    pub(crate) commit: signals::Gate,
    pub(crate) settled: signals::Gate,
    pub(crate) closed: signals::Gate,
}

pub struct Deferred {
    pub(crate) waiting: signals::Gate,
    pub(crate) release: signals::Gate,
    pub(crate) cancel: Option<close::Reason>,
}

pub struct State<'d> {
    pub(crate) audit: Rc<Report>,

    pub(crate) decode: Decode,
    pub(crate) target: Cell<Option<ready::Target<'d>>>,
    pub(crate) phase: Rc<Cell<u8>>,
    pub(crate) stages: Stages,
    deferred: Option<Deferred>,
}

impl<'d> Session<'d> for Value<State<'d>> {
    type Codec = Decode;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Send = Shared;
    type Requests = request::Disabled;

    fn codec(&self) -> &Decode {
        &self.decode
    }
}

impl<'d> Parser<'d> for Value<State<'d>> {
    type Response = response::Resume<Head, Pending>;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<response::Delivery<Head>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = 'decode: {
            let limit = input.limit();
            let (storage, state) = input.parts();
            if let Err(cause) = self.decode.parsed(state) {
                break 'decode codec::Step::rejected(self.reject(cause));
            }
            codec::Step::wait(storage, limit, None)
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
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = 'decode: {
            let input = input.parts();
            let (storage, state) = input;
            let head = match self.decode.finish(state, storage.as_ref()) {
                Ok(head) => head,
                Err(cause) => break 'decode Err(self.reject(cause)),
            };
            Ok(codec::Finish::Item(self.prepare(head)))
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl State<'_> {
    fn reject(&self, cause: Error) -> response::Delivery<Head> {
        self.audit.faults.record(Switch(cause));
        response::Delivery::Committed
    }

    fn prepare(&self, head: Head) -> response::Delivery<Head> {
        let phase = self.phase.get();
        if phase == 0 {
            self.phase.set(1);
            self.stages.blocked.hit();
            if let Some(target) = self.target.get() {
                if self.deferred.is_none() {
                    target.wake();
                }
                return response::Delivery::RetryInput;
            }
            return self.reject(Error::Unregistered);
        }
        if phase != 1 {
            return self.reject(Error::Phase {
                actual: phase,
                expected: 1,
            });
        }
        self.phase.set(2);
        response::Delivery::Prepared(head)
    }
}

impl<'d> Resume<'d, Head, Pending> for Value<State<'d>> {
    fn commit<A: work::Admission>(
        &mut self,
        item: response::Committed<Head>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<Pending> {
        let Head = item.into_inner();
        let actual = self.phase.replace(3);
        if actual != 2 {
            self.audit.faults.record(Switch(Error::Phase {
                actual,
                expected: 2,
            }));
        }
        self.stages.commit.hit();
        response::Settlement::Yield(Pending)
    }

    fn settle<A: work::Admission>(
        &mut self,
        _: response::Item<Pending>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<Pending> {
        let actual = self.phase.replace(4);
        if actual != 3 {
            self.audit.faults.record(Switch(Error::Phase {
                actual,
                expected: 3,
            }));
        }
        self.stages.settled.hit();
        response::Settlement::Ready
    }
}

impl<'d> Output<'d> for Value<State<'d>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        if self.target.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !context.sink.is_empty() {
            self.audit.faults.record(Switch(Error::PendingOutput));
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(&mut self, payload: o3::mem::slot::Occupied<'_, Self::Send>, _: &mut region::Token<region::Identity<'d, 1>>) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d> admit::Register<'d> for Value<State<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.target.set(Some(active.ready()));
        app::Admission::Attached
    }
}

impl<'d> session::Connected<'d> for Value<State<'d>> {
    type Activation = Registered;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        if self.target.get() != Some(ctx.ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}

impl AsRef<Report> for State<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for Value<State<'d>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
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
        let actual = self.phase.get();
        if actual != 0 {
            self.audit.faults.record(Switch(Error::Phase {
                actual,
                expected: 0,
            }));
        }
    }

    fn disconnect(&mut self, ctx: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        let cancel = self.deferred.as_ref().and_then(|wait| wait.cancel);
        let expected = if let Some(reason) = cancel {
            if *ctx.reason() != reason {
                self.audit.faults.record(Switch(Error::Close(*ctx.reason())));
            }
            1
        } else {
            4
        };
        let actual = self.phase.get();
        if actual != expected {
            self.audit
                .faults
                .record(Switch(Error::Phase { actual, expected }));
        }
        self.stages.closed.hit();
    }
}

impl<'d> Scheduling<'d> for Value<State<'d>> {
    fn park(&mut self, _: &mut Park<'_, '_, 'd>) {
        if self.phase.get() == 1
            && self
                .deferred
                .as_ref()
                .is_some_and(|wait| wait.release.hits() != 0)
            && let Some(target) = self.target.get()
        {
            target.wake();
        }
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.phase.get() == 1
            && let Some(wait) = &self.deferred
            && wait.release.hits() == 0
            && wait.waiting.hits() == 0
        {
            wait.waiting.hit();
        }
        ControlFlow::Continue(())
    }
}
impl<'d> Target<'d, KeyTag<0>, 1> for Value<State<'d>> {}

pub struct Eof {
    pub(crate) audit: Rc<Report>,
    pub(crate) decode: Decode,
    pub(crate) phase: Rc<Cell<u8>>,
    pub(crate) stages: Stages,
    pub(crate) deferred: Option<Deferred>,
}

impl Eof {
    pub fn into_state<'d>(self) -> Value<State<'d>> {
        Value::new(State {
            audit: self.audit,
            decode: self.decode,
            target: Cell::new(None),
            phase: self.phase,
            stages: self.stages,
            deferred: self.deferred,
        })
    }
}
