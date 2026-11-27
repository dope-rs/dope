use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{route::KeyTag, schedule::ready},
    io::socket,
};
use dope_manifold::client::{
    app::{self, admit::Registered, connect::Full, failure::Observed, request},
    attempt, close, conn,
    session::{
        self, Output, Parser, ReceiveMode, Retirement, Scheduling, Session, Target,
        app::{admit, drain::Ready},
        codec,
        response, turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_test::harness::signals;
use o3::{
    base::{cell::region},
    buffer::{self, hold, resident, storage::Shared},
};

use crate::common::scenario::case::Value;
use crate::common::{
    manifold::client::{
        Report,
        error::{self, Error::Switch},
        switch::{
            Error,
            decode::{self, Decode, Head},
            terminal::queued,
        },
    },
};

pub struct Retry<'d> {
    pub(crate) audit: Rc<Report>,

    pub(crate) decode: Decode,
    pub(crate) target: Rc<Cell<Option<ready::Target<'d>>>>,
    pub(crate) suffix: Rc<Cell<*const u8>>,
    pub(crate) tries: Rc<Cell<usize>>,
    pub(crate) released: Rc<Cell<bool>>,
    pub(crate) closing: bool,
    pub(crate) stages: Stages,
}

pub struct Stages {
    pub(crate) input: Rc<Cell<Option<session::Input>>>,
    pub(crate) blocked: signals::Gate,
    pub(crate) commit: signals::Gate,
    pub(crate) cleared: signals::Gate,
    pub(crate) retired: Option<signals::Gate>,
    pub(crate) terminal: Option<Rc<queued::State>>,
}

impl Retry<'_> {
    fn check(&self) {
        let tried = self.tries.get();
        let limit = if self.closing {
            1
        } else {
            self.decode.attempts.get()
        };
        if tried != limit {
            self.audit.faults.record(Switch(Error::Attempts {
                actual: tried,
                limit,
            }));
        }
    }
}

impl<'d> Session<'d> for Value<Retry<'d>> {
    type Codec = Decode;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;
    fn codec(&self) -> &Decode {
        &self.decode
    }

    fn mode(&self, _: conn::Id<'d, KeyTag<0>>, _: &()) -> ReceiveMode {
        if self.tries.get() != 0 && !self.released.get() {
            ReceiveMode::Paused
        } else if self.stages.terminal.is_some() && self.tries.get() == self.decode.attempts.get() {
            ReceiveMode::Duplex
        } else {
            ReceiveMode::Framed
        }
    }

    fn eof(
        &mut self,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> app::Eof {
        match &self.stages.terminal {
            Some(terminal) => {
                terminal.events.record(queued::Event::Eof);
                app::Eof::Retain
            }
            None => app::Eof::Close,
        }
    }
}

impl<'d> Parser<'d> for Value<Retry<'d>> {
    type Response = response::Immediate;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (storage, state) = input.parts();
            self.decode
                .decode(storage, state, limit, |result| {
                    let delivery = self.deliver(result);
                    if self.closing && delivery == response::Direct::RetryInput {
                        context.request(close::Directive::cut_final(close::Reason::Protocol));
                    }
                    delivery
                })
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
        let ended = {
            let input = input.parts();
            self.decode.finish(input, &self.audit)
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl Retry<'_> {
    fn deliver(&self, result: Result<Head, decode::Error>) -> response::Direct {
        match result {
            Ok(head) => {
                let attempt = self.tries.get();
                self.tries.set(attempt + 1);
                if attempt == 0 {
                    self.suffix.set(head.suffix);
                    self.stages.blocked.hit();
                    return response::Direct::RetryInput;
                }
                if attempt == 1 && head.suffix != self.suffix.get() {
                    self.audit.faults.record(Switch(Error::Suffix {
                        actual: head.suffix,
                        expected: self.suffix.get(),
                    }));
                }
                self.stages.commit.hit();
                if let Some(terminal) = &self.stages.terminal {
                    terminal.events.record(queued::Event::Input);
                }
            }
            Err(cause) => self.audit.faults.record(error::Error::Decode(cause)),
        }
        response::Direct::Committed
    }
}

impl<'d> Output<'d> for Value<Retry<'d>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        input: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        self.stages.input.set(Some(input));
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

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d> admit::Register<'d> for Value<Retry<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.target.set(Some(active.ready()));
        app::Admission::Attached
    }
}

impl<'d> session::Connected<'d> for Value<Retry<'d>> {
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

impl AsRef<Report> for Retry<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for Value<Retry<'d>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        if let Some(terminal) = &self.stages.terminal {
            terminal.events.record(queued::Event::Failed(cause));
        } else {
            self.audit.faults.record(error::Error::Receive(cause));
        }
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.check();
    }

    fn clear_send<'turn>(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        self.stages.cleared.hit();
        egress::Cleared::Done
    }

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if self.stages.terminal.is_some() {
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn disconnect(&mut self, ctx: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.check();
        if let Some(retired) = &self.stages.retired {
            let reason = if self.closing {
                close::Reason::Protocol
            } else if let Some(terminal) = &self.stages.terminal {
                terminal.events.record(queued::Event::Closed(*ctx.reason()));
                close::Reason::Transport
            } else {
                close::Reason::Remote
            };
            if *ctx.reason() != reason {
                self.audit.faults.record(Switch(Error::Close(*ctx.reason())));
            }
            retired.hit();
        }
    }
}

impl<'d> Scheduling<'d> for Value<Retry<'d>> {}
impl<'d> Target<'d, KeyTag<0>, 1> for Value<Retry<'d>> {}
