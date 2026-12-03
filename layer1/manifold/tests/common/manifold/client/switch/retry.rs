use std::{cell::Cell, convert::Infallible, ops::ControlFlow, rc::Rc};

use dope_core::driver::schedule::app::Work;
use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open,
        session::{
            self,
            response::{flow, work},
        },
    },
    network::{conn::egress, wire},
};
use dope_test::harness::signals;
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use crate::common::manifold::client::{
    self,
    Error::Switch,
    Report,
    switch::{Error, decode::Decode, terminal::queued},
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

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Retry<'d> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

    fn eof(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: receive::End,
    ) -> bool {
        match &self.stages.terminal {
            Some(terminal) => {
                terminal.events.record(queued::Event::Eof);
                true
            }
            None => false,
        }
    }

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        input: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        self.stages.input.set(Some(input));
        if self.target.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !sink.is_empty() {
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
        payload: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        if let Some(terminal) = &self.stages.terminal {
            terminal.events.record(queued::Event::Failed(cause));
        } else {
            self.audit.faults.record(client::Error::Receive(cause));
        }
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
        self.check();
    }

    fn clear_send(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.stages.cleared.hit();
        egress::Cleared::Done
    }

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if self.stages.terminal.is_some() {
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.check();
        if let Some(retired) = &self.stages.retired {
            let expected = if self.closing {
                close::Reason::Protocol
            } else if let Some(terminal) = &self.stages.terminal {
                terminal.events.record(queued::Event::Closed(*reason));
                close::Reason::Transport
            } else {
                close::Reason::Remote
            };
            if *reason != expected {
                self.audit.faults.record(Switch(Error::Close(*reason)));
            }
            retired.hit();
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Retry<'d> {
    type Codec = Decode;
    type Pending = Infallible;

    fn codec(&self) -> &Decode {
        &self.decode
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if self.tries.get() != 0 && !self.released.get() {
            *input.parts().3 = flow::Pending::InputBlocked;
            return Ok(false);
        }
        let duplex =
            self.stages.terminal.is_some() && self.tries.get() == self.decode.attempts.get();
        if !input.next(work, duplex)? {
            return Ok(false);
        }
        if duplex {
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            input.direct();
            return Ok(false);
        }
        let limit = input.limit();
        let (storage, state, _, _) = input.parts();
        match self.decode.decode(storage, state, limit) {
            ControlFlow::Break(Ok(false)) => {
                let next = input.wait(None);
                input.direct();
                next
            }
            ControlFlow::Break(more) => {
                input.direct();
                more?;
                input.preserve()?;
                Ok(true)
            }
            ControlFlow::Continue(Err(cause)) => {
                self.audit.faults.record(client::Error::Decode(cause));
                input.direct();
                close.request(close::Directive::reconnect(close::Reason::Protocol));
                Ok(false)
            }
            ControlFlow::Continue(Ok((head, selected))) => {
                let attempt = self.tries.get();
                self.tries.set(attempt + 1);
                if attempt == 0 {
                    self.suffix.set(head.suffix);
                    self.stages.blocked.hit();
                    if self.closing {
                        close.request(close::Directive::cut_final(close::Reason::Protocol));
                    }
                    drop(selected);
                    *input.direct() = flow::Pending::InputBlocked;
                    return Ok(false);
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
                selected.commit();
                input.direct();
                Ok(true)
            }
        }
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        if let Err(cause) = self.decode.finish(input.parts().1) {
            self.audit.faults.record(client::Error::Decode(cause));
            input.clear(&self.decode);
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            return Ok(true);
        }
        input.clear(&self.decode);
        Ok(true)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Retry<'d> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.target.set(Some(active.ready()));
        app::Admission::Attached
    }

    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, ready) = active.into_parts();
        if self.target.get() != Some(ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}

impl AsRef<Report> for Retry<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Retry<'d> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Retry<'d> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}
