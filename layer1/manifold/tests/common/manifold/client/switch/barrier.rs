use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open as opening, session,
    },
    network::{connection::egress, wire},
};
use dope_test::harness::{
    observe::Trace,
    signals::{self, Progress as _},
};
use o3::{base::cell::region, buffer::storage::Shared};

use crate::common::manifold::client::{
    Report,
    error::{self, Error::Switch},
    switch::{Error, decode::Decode},
};

#[derive(Clone, Copy, Debug)]
pub enum Mode {
    Duplex,
    Yield,
    Blocked,
}

#[derive(Clone)]
pub struct Bytes {
    pub(crate) suffix: Rc<Cell<*const u8>>,
    pub(crate) raw: Rc<Cell<Vec<u8>>>,
    pub(crate) expected: &'static [u8],
}

impl Bytes {
    pub fn snapshot(&self) -> Vec<u8> {
        let raw = self.raw.take();
        let bytes = raw.clone();
        self.raw.set(raw);
        bytes
    }
}

pub struct Gates<'d> {
    pub(crate) target: Rc<Cell<Option<ready::Target<'d>>>>,
    pub(crate) settlements: Rc<Cell<usize>>,
    pub(crate) input: Rc<Cell<Option<session::Input>>>,
    pub(crate) pending_input: Rc<Cell<Option<session::Input>>>,
    pub(crate) receipts: Rc<Trace<(u32, bool), 2>>,
    pub(crate) head: signals::Gate,
    pub(crate) duplex: signals::Gate,
    pub(crate) quarantine: signals::Gate,
    pub(crate) retired: signals::Gate,
}

pub struct Barrier<'d> {
    pub(crate) audit: Rc<Report>,

    pub(crate) decode: Decode,
    pub(crate) attempt: Cell<Option<attempt::Id<'d, KeyTag<0>>>>,
    pub(crate) mode: Rc<Cell<Option<bool>>>,
    pub(crate) bytes: Bytes,
    pub(crate) gates: Gates<'d>,
    pub(crate) behavior: Mode,
    pub(crate) pending: bool,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Barrier<'d> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = u32;
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

    fn receipt(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: &region::Token<region::Identity<'d>>,
    ) -> u32 {
        self.decode.prefix.hits()
    }

    fn received(
        &mut self,
        receipt: u32,
        has_prefix: bool,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.gates.receipts.record((receipt, has_prefix));
    }

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        close: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        input: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        self.gates.input.set(Some(input));
        if self.pending && self.gates.pending_input.get().is_none() {
            self.gates.pending_input.set(Some(input));
        }
        if self.attempt.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !sink.is_empty() {
            self.audit.faults.record(Switch(Error::PendingOutput));
        }
        if self.pending && matches!(self.behavior, Mode::Yield | Mode::Blocked) {
            close.request(close::Directive::cut_final(close::Reason::Protocol));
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

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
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
        let framed = self.mode.get() == Some(false);
        let duplex = self.mode.get() == Some(true);
        if match self.behavior {
            Mode::Duplex => !duplex,
            Mode::Yield | Mode::Blocked => !framed || !self.pending,
        } {
            self.audit.faults.record(Switch(Error::Mode {
                actual: self.behavior,
                framed,
                duplex,
                pending: self.pending,
            }));
        }
        self.gates.quarantine.hit();
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        if self.attempt.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        let bytes = self.bytes.snapshot();
        let settled = self.gates.settlements.get();
        if match self.behavior {
            Mode::Duplex => bytes.as_slice() != self.bytes.expected,
            Mode::Yield | Mode::Blocked => !bytes.is_empty() || settled != 2,
        } {
            self.audit.faults.record(Switch(Error::Retired {
                bytes,
                settlements: settled,
            }));
        }
        self.gates.retired.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Barrier<'d> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.attempt.set(Some(active.attempt()));
        self.gates.target.set(Some(active.ready()));
        app::Admission::Attached
    }

    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (attempt, _, _, ready) = activation.into_parts();
        if self.attempt.get() != Some(attempt.id()) {
            self.audit.faults.record(Switch(Error::AttemptMismatch));
        }
        if self.gates.target.get() != Some(ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Barrier<'d> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Barrier<'d> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}
