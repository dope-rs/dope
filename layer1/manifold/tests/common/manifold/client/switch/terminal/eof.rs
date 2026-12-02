use dope_core::{
    driver::{self, route::KeyTag, schedule},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open as opening,
        session::{
            self,
            response::{flow::Pending, work},
        },
    },
    network::{
        connection::egress,
        wire::{self, Identity},
    },
};
use dope_test::harness::signals::LocalGate;
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use super::Terminal;
use crate::common::manifold::client::{
    error::{self, Error::Switch},
    switch,
};

pub struct Eof {
    pub(crate) conn: LocalGate,
    pub(crate) partial: LocalGate,
    pub(crate) full: LocalGate,
    pub(crate) reason: close::Reason,
}

impl super::Limit for Eof {
    const MAX: usize = 2;
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for &Terminal<Eof> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: schedule::ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &<Identity as wire::Spec>::Connection<'w, KeyTag<0>>,
    ) {
        if !sink.is_empty() {
            self.audit
                .faults
                .record(Switch(switch::Error::PendingOutput));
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
        payload: slot::Occupied<'_, Self::Send>,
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
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(cause));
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
        self.check_phase(self.phase.get(), 0);
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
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
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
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
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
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
        *target = Pending::Ready(());
        Ok(true)
    }

    fn resume<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        _: &impl close::Request,
        _: schedule::ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, pending) = input.parts();
        match pending {
            Pending::Ready(_) | Pending::Blocked(_) => {}
            Pending::Idle(_) | Pending::InputReady | Pending::InputBlocked => return,
        }
        self.check_phase(self.phase.replace(3), 2);
        self.settled.handle().hit();
        *pending = Pending::default();
    }
}

impl<'w, 'd: 'w> app::Connected<'w, 'd, Identity> for &Terminal<Eof> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Self::Send>,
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
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w> app::Exhausted<'w, 'd, Identity> for &Terminal<Eof> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}
