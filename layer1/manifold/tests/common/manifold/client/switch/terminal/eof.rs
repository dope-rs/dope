use dope_core::driver::{self, route::KeyTag};
use dope_manifold::client::{Destination, app::SendEvents};
use dope_manifold::network::conn::egress::metadata::Queue;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close,
        conn::{self, open},
        session::{
            self,
            codec::{self, staging::Buffered},
            response::{self, work},
        },
    },
    network::wire::Identity,
};
use dope_test::harness::signals::LocalGate;
use o3::{
    base::cell::region,
    buffer::{
        resident::{self, staging},
        storage::Shared,
    },
    mem::slot,
};
use std::{cell::Cell, task::Poll};

use crate::common::manifold::client::{self, Error::Switch, Report, switch};

pub struct Eof {
    pub(crate) conn: LocalGate,
    pub(crate) received: [LocalGate; 2],
    pub(crate) audit: Report,
    pub(crate) phase: Cell<u8>,
    pub(crate) commit: LocalGate,
    pub(crate) settled: LocalGate,
    pub(crate) closed: LocalGate,
    reason: close::Reason,
}

impl Eof {
    pub fn new(reason: close::Reason) -> Self {
        Self {
            conn: LocalGate::new(),
            received: [LocalGate::new(), LocalGate::new()],
            audit: Report::default(),
            phase: Cell::new(0),
            commit: LocalGate::new(),
            settled: LocalGate::new(),
            closed: LocalGate::new(),
            reason,
        }
    }

    fn check_phase(&self, actual: u8, expected: u8) {
        if actual != expected {
            self.audit
                .faults
                .record(Switch(switch::Error::Phase { actual, expected }));
        }
    }
}

impl codec::Codec for Eof {
    type Staging = Buffered;
    type State<'d, P: resident::Payer> = bool;
    type Storage<S> = S;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(1, 2)
    }

    fn input<'d, S, P: resident::Payer>(&self, source: S, _: resident::Budget<'d, P>) -> (S, bool) {
        (source, false)
    }
}

impl<'d> app::Prepare<'d, (), Shared> for &mut &Eof {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if !out.queue.is_empty() {
            self.audit
                .faults
                .record(Switch(switch::Error::PendingOutput));
        }
    }
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for &Eof {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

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
        if *reason != self.reason {
            self.audit
                .faults
                .record(Switch(switch::Error::Close(*reason)));
        }
        let expected = if self.reason == close::Reason::Remote {
            3
        } else {
            0
        };
        self.check_phase(self.phase.get(), expected);
        self.closed.handle().hit();
    }
}

impl<'w, 'd: 'w> session::Parser<'w, 'd, Identity> for &Eof {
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
        self.check_phase(self.phase.get(), 0);
    }

    type Observation = ();
    type Codec = Eof;
    type Pending = ();

    const DRIVER_ADMISSION: bool = true;

    fn codec(&self) -> &Self::Codec {
        self
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: Destination<'_, 'd, Self::Send>,
        _: &resident::Budget<'d, crate::common::Path>,
        _: &mut A,
        _: &conn::Closing,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let (storage, state, _, _) = input.parts();
        *state = true;
        match storage.as_ref().len() {
            1 => self.received[0].handle().hit(),
            2 => self.received[1].handle().hit(),
            _ => {}
        }
        input.wait_eof()
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: Destination<'_, 'd, Self::Send>,
        _: &resident::Budget<'d, crate::common::Path>,
        _: &mut A,
        close: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let cause = {
            let (storage, state, _, _) = input.parts();
            if !*state {
                Some(switch::Error::UnparsedEof)
            } else if storage.as_ref() != b"TT" {
                Some(switch::Error::TerminalBytes(storage.as_ref().to_vec()))
            } else {
                None
            }
        };
        if let Some(cause) = cause {
            self.audit.faults.record(Switch(cause));
            input.clear(self.codec());
            close.request(close::Directive::reconnect(close::Reason::Protocol));
            return Ok(true);
        }
        self.check_phase(self.phase.replace(1), 0);
        let target = input.clear(self.codec());
        self.check_phase(self.phase.replace(2), 1);
        self.commit.handle().hit();
        *target = response::Pending::Value(Poll::Ready(()), ());
        Ok(true)
    }
}

impl<'w, 'd: 'w> app::Connected<'w, 'd, Identity> for &Eof {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.check_phase(self.phase.get(), 0);
        self.conn.handle().hit();
    }
}

impl<'w, 'd: 'w> app::Failed<'w, 'd, Identity> for &Eof {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w> app::Exhausted<'w, 'd, Identity> for &Eof {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

impl<'t, 'd> response::Resume<'d, &'t Eof, (), KeyTag<0>> for () {
    fn resume<A: work::Admission>(
        pending: response::Ready<'_, Self>,
        app: &mut &'t Eof,
        _: &mut (),
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        app.check_phase(app.phase.replace(3), 2);
        app.settled.handle().hit();
        pending.clear();
    }
}
