use crate::common::manifold::client::Case;
use dope_manifold::client::{Destination, app::SendEvents};
use dope_manifold::network::conn::egress::metadata::Queue;
use dope_manifold::network::wire::terminal;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, rc::Rc, task::Poll};

use dope_core::driver::schedule::app::Work;
use dope_core::driver::{self, route::KeyTag};
use dope_core::executor::root;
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
use dope_test::harness::{peer, signals};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use crate::common::manifold::client::{
    self,
    Error::Switch,
    switch::{Error, barrier::Output, decode::Decode, terminal::queued},
};

pub struct Retry<'d> {
    pub(crate) decode: Decode,
    pub(crate) suffix: *const u8,
    pub(crate) closing: bool,
    pub(crate) stages: Rc<Stages<'d>>,
}

#[derive(Default)]
pub struct Stages<'d> {
    pub(crate) output: Output<'d, Option<session::Input>>,
    pub(crate) tries: Cell<usize>,
    pub(crate) released: Cell<bool>,
    pub(crate) blocked: signals::Gate,
    pub(crate) commit: signals::Gate,
    pub(crate) cleared: signals::Gate,
    pub(crate) retired: Option<signals::Gate>,
    pub(crate) terminal: Option<Rc<queued::State>>,
}

impl Case<Retry<'_>> {
    fn check(&self) {
        let tried = self.state.stages.tries.get();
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
        let output = &self.state.stages.output;
        output.input.set(Some(out.input));
        self.audit
            .prepared(output.target.get().is_some(), &out.queue);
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
        _: Destination<'_, 'd, Shared>,
        _: &resident::Budget<'d, crate::common::Path>,
        work: &mut A,
        close: &conn::Closing,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let stages = &self.state.stages;
        let attempt = stages.tries.get();
        if attempt != 0 && !stages.released.get() {
            *input.parts().3 = response::Pending::InputBlocked;
            return Ok(false);
        }
        let duplex = stages.terminal.is_some() && attempt == self.state.decode.attempts.get();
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
        let (head, selected) = match self.state.decode.decode(storage, state, limit) {
            Ok(parsed) => parsed,
            Err(partial) => return partial.resume(input, close, &self.audit),
        };
        stages.tries.set(attempt + 1);
        if attempt == 0 {
            self.state.suffix = head.suffix;
            stages.blocked.hit();
            if self.state.closing {
                close.request(close::Directive::cut_final(close::Reason::Protocol));
            }
            drop(selected);
            *input.direct() = response::Pending::InputBlocked;
            return Ok(false);
        }
        if attempt == 1 && head.suffix != self.state.suffix {
            self.audit.faults.record(Switch(Error::Suffix {
                actual: head.suffix,
                expected: self.state.suffix,
            }));
        }
        stages.commit.hit();
        if let Some(terminal) = &stages.terminal {
            terminal.events.record(queued::Event::Input);
        }
        selected.commit();
        input.direct();
        Ok(true)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: Destination<'_, 'd, Shared>,
        _: &resident::Budget<'d, crate::common::Path>,
        work: &mut A,
        close: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let poll = self.state.decode.finish(input, work, close, &self.audit);
        Ok(poll.is_ready())
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Retry<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.state.stages.output.target.set(Some(active.ready()));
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
        self.audit
            .connected(self.state.stages.output.target.get(), active.ready());
    }
}

pub struct Suffix<'a> {
    pub(crate) stream: &'a peer::Stream<'a>,
    pub(crate) rest: &'a [u8],
}

impl<'d> root::Root<'d> for Suffix<'_> {
    const ADMITTED: bool = true;
    type Output = Result<(), peer::Error>;
    fn poll(call: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, target, _, _) = call.into_parts();
        let this = this.get_mut();
        match this.stream.write(this.rest) {
            Ok(0) => return Poll::Ready(Err(peer::Error::WriteZero)),
            Ok(count) => this.rest = &this.rest[count..],
            Err(peer::Error::Syscall(error)) if error.is_block() || error.is_intr() => {}
            Err(error) => return Poll::Ready(Err(error)),
        }
        if this.rest.is_empty() {
            Poll::Ready(Ok(()))
        } else {
            target.wake();
            Poll::Pending
        }
    }
}
