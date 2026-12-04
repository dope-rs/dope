use dope_manifold::app::{Maintain, Park};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, ops::ControlFlow, rc::Rc};

use dope_core::driver::{
    self,
    route::KeyTag,
    schedule::{self, clock, ready},
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close,
        conn::{self, open},
        session::{
            self,
            response::{self, work},
        },
    },
    network::wire::Identity,
};
use dope_test::harness::signals::{self, Progress as _};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use crate::common::manifold::client::{self, Error::Switch, Report, switch::Error};

pub mod decode;
use decode::{Decode, Head};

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

pub struct Eof<'d> {
    pub(crate) audit: Rc<Report>,
    pub(crate) decode: Decode,
    pub(crate) target: Cell<Option<ready::Target<'d>>>,
    pub(crate) phase: Rc<Cell<u8>>,
    pub(crate) stages: Stages,
    pub(crate) deferred: Option<Deferred>,
}

impl Eof<'_> {
    fn reject(&self, cause: Error) {
        self.audit.faults.record(Switch(cause));
    }
}

impl<'d> Maintain<'d> for &Eof<'d> {
    fn park(self, _: Park<'_, '_, 'd>) {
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
}

impl<'d> app::Prepare<'d, (), Shared> for &mut Eof<'d> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if self.target.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !out.queue.is_empty() {
            self.audit.faults.record(Switch(Error::PendingOutput));
        }
    }
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for Eof<'d> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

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
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(cause));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let cancel = self.deferred.as_ref().and_then(|wait| wait.cancel);
        let expected = if let Some(expected) = cancel {
            if *reason != expected {
                self.audit.faults.record(Switch(Error::Close(*reason)));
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

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(&*self)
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

impl<'w, 'd: 'w> session::Parser<'w, 'd, Identity> for Eof<'d> {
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

    type Observation = ();
    type Codec = Decode;
    type Pending = ();

    fn codec(&self) -> &Decode {
        &self.decode
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let (_, state, _, _) = input.parts();
        if let Err(cause) = self.decode.parsed(state) {
            self.reject(cause);
            input.direct();
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            return Ok(false);
        }
        input.wait(None)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if input.admit(work).is_pending() {
            return Ok(false);
        }
        let result = {
            let (storage, state, _, _) = input.parts();
            self.decode.finish(state, storage.as_ref())
        };
        let Head = match result {
            Ok(head) => head,
            Err(cause) => {
                self.reject(cause);
                input.clear(&self.decode);
                close.request(close::Directive::reconnect(close::Reason::Protocol));
                return Ok(true);
            }
        };
        let phase = self.phase.get();
        if phase == 0 {
            self.phase.set(1);
            self.stages.blocked.hit();
            if let Some(target) = self.target.get() {
                if self.deferred.is_none() {
                    target.wake();
                }
                return Ok(false);
            }
            self.reject(Error::Unregistered);
            input.clear(&self.decode);
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            return Ok(true);
        }
        if phase != 1 {
            self.reject(Error::Phase {
                actual: phase,
                expected: 1,
            });
            input.clear(&self.decode);
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            return Ok(true);
        }
        self.phase.set(2);
        let target = input.clear(&self.decode);
        let actual = self.phase.replace(3);
        if actual != 2 {
            self.audit.faults.record(Switch(Error::Phase {
                actual,
                expected: 2,
            }));
        }
        self.stages.commit.hit();
        *target = response::raw::Pending::Ready(());
        Ok(true)
    }
}

impl<'w, 'd: 'w> app::Connected<'w, 'd, Identity> for Eof<'d> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.target.set(Some(active.ready()));
        app::Admission::Attached
    }

    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, ready) = active.into_parts();
        if self.target.get() != Some(ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}

impl<'w, 'd: 'w> app::Failed<'w, 'd, Identity> for Eof<'d> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w> app::Exhausted<'w, 'd, Identity> for Eof<'d> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

impl<'d> response::Resume<'d, Eof<'d>, (), KeyTag<0>> for () {
    fn resume<A: work::Admission>(
        pending: response::raw::Ready<'_, Self>,
        app: &mut Eof<'d>,
        _: &mut (),
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        let actual = app.phase.replace(4);
        if actual != 3 {
            app.audit.faults.record(Switch(Error::Phase {
                actual,
                expected: 3,
            }));
        }
        app.stages.settled.hit();
        pending.clear();
    }
}
