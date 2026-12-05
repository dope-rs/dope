use crate::common::manifold::client::Case;
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use dope_manifold::network::wire::terminal;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, rc::Rc};

use dope_core::driver::schedule::app::Work;
use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        close,
        conn::{self},
        session::{
            self,
            response::{self, work},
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
    switch::{Error, decode::Decode, terminal::queued},
};

pub struct Retry<'d> {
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

impl Case<Retry<'_>> {
    fn check(&self) {
        let tried = self.state.tries.get();
        let limit = if self.state.closing {
            1
        } else {
            self.state.decode.attempts.get()
        };
        if tried != limit {
            self.audit.faults.record(Switch(Error::Attempts {
                actual: tried,
                limit,
            }));
        }
    }
}

impl<'d> app::Prepare<'d, (), Shared> for &mut Case<Retry<'d>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        self.state.stages.input.set(Some(out.input));
        if self.state.target.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !out.queue.is_empty() {
            self.audit.faults.record(Switch(Error::PendingOutput));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Case<Retry<'d>> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

    fn eof(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: terminal::End,
    ) -> ControlFlow<()> {
        match &self.state.stages.terminal {
            Some(terminal) => {
                terminal.events.record(queued::Event::Eof);
                ControlFlow::Continue(())
            }
            None => ControlFlow::Break(()),
        }
    }

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<true>())
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        if let Some(terminal) = &self.state.stages.terminal {
            terminal.events.record(queued::Event::Failed(cause));
        } else {
            self.audit.faults.record(client::Error::Receive(cause));
        }
    }

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if self.state.stages.terminal.is_some() {
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.check();
        if let Some(retired) = &self.state.stages.retired {
            let expected = if self.state.closing {
                close::Reason::Protocol
            } else if let Some(terminal) = &self.state.stages.terminal {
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

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Case<Retry<'d>> {
    fn clear_send(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.state.stages.cleared.hit();
        egress::Cleared::Done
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

    type Observation = ();
    type Codec = Decode;
    type Pending = Infallible;

    fn codec(&self) -> &Decode {
        &self.state.decode
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if self.state.tries.get() != 0 && !self.state.released.get() {
            *input.parts().3 = response::raw::Pending::InputBlocked;
            return Ok(false);
        }
        let duplex = self.state.stages.terminal.is_some()
            && self.state.tries.get() == self.state.decode.attempts.get();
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
        match self.state.decode.decode(storage, state, limit) {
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
                let attempt = self.state.tries.get();
                self.state.tries.set(attempt + 1);
                if attempt == 0 {
                    self.state.suffix.set(head.suffix);
                    self.state.stages.blocked.hit();
                    if self.state.closing {
                        close.request(close::Directive::cut_final(close::Reason::Protocol));
                    }
                    drop(selected);
                    *input.direct() = response::raw::Pending::InputBlocked;
                    return Ok(false);
                }
                if attempt == 1 && head.suffix != self.state.suffix.get() {
                    self.audit.faults.record(Switch(Error::Suffix {
                        actual: head.suffix,
                        expected: self.state.suffix.get(),
                    }));
                }
                self.state.stages.commit.hit();
                if let Some(terminal) = &self.state.stages.terminal {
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
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if input.admit(work).is_pending() {
            return Ok(false);
        }
        if let Err(cause) = self.state.decode.finish(input.parts().1) {
            self.audit.faults.record(client::Error::Decode(cause));
            input.clear(&self.state.decode);
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            return Ok(true);
        }
        input.clear(&self.state.decode);
        Ok(true)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Retry<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.state.target.set(Some(active.ready()));
        app::Admission::Attached
    }

    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, ready) = active.into_parts();
        if self.state.target.get() != Some(ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}
