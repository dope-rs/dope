use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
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
use dope_test::harness::signals::LocalGate;
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use crate::common::manifold::client::switch::terminal::{Limit, Terminal};
use crate::common::manifold::client::{self, Error::Switch, switch};

pub struct Eof {
    pub(crate) conn: LocalGate,
    pub(crate) partial: LocalGate,
    pub(crate) full: LocalGate,
    pub(crate) reason: close::Reason,
}

impl Limit for Eof {
    const MAX: usize = 2;
}

impl<'d> app::Prepare<'d, (), Shared> for &mut &Terminal<Eof> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if !out.queue.is_empty() {
            self.audit
                .faults
                .record(Switch(switch::Error::PendingOutput));
        }
    }
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for &Terminal<Eof> {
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
        let expected = if self.input.reason == close::Reason::Remote {
            3
        } else {
            0
        };
        self.retired(*reason, self.input.reason, expected);
    }
}

impl<'w, 'd: 'w> session::Parser<'w, 'd, Identity> for &Terminal<Eof> {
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
    type Codec = Terminal<Eof>;
    type Pending = ();

    fn codec(&self) -> &Self::Codec {
        self
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let (storage, state, _, _) = input.parts();
        *state = true;
        match storage.as_ref().len() {
            1 => self.input.partial.handle().hit(),
            2 => self.input.full.handle().hit(),
            _ => {}
        }
        input.wait_eof()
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
        self.prepared();
        let target = input.clear(self.codec());
        self.check_phase(self.phase.replace(2), 1);
        self.commit.handle().hit();
        *target = response::raw::Pending::Ready(());
        Ok(true)
    }
}

impl<'w, 'd: 'w> app::Connected<'w, 'd, Identity> for &Terminal<Eof> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.check_phase(self.phase.get(), 0);
        self.input.conn.handle().hit();
    }
}

impl<'w, 'd: 'w> app::Failed<'w, 'd, Identity> for &Terminal<Eof> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w> app::Exhausted<'w, 'd, Identity> for &Terminal<Eof> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

impl<'t, 'd> response::Resume<'d, &'t Terminal<Eof>, (), KeyTag<0>> for () {
    fn resume<A: work::Admission>(
        pending: response::raw::Ready<'_, Self>,
        app: &mut &'t Terminal<Eof>,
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
