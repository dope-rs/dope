use std::{cell::Cell, num::NonZero, ops::ControlFlow, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::transfer,
};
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
use dope_test::harness::{
    observe::Trace,
    signals::{self, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{self, resident, storage::Shared},
    mem::slot,
};

use crate::common::manifold::client::{
    self,
    Error::Switch,
    Report,
    switch::{
        Error,
        decode::{Decode, Head},
    },
};

#[derive(Clone, Copy, Debug)]
pub enum Mode {
    Duplex,
    Yield,
    Blocked,
}

#[derive(Clone)]
pub struct Bytes<'d> {
    pub(crate) suffix: Rc<Cell<*const u8>>,
    pub(crate) raw: Rc<Cell<Vec<u8>>>,
    pub(crate) expected: &'d [u8],
}

impl Bytes<'_> {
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
    pub(crate) input: Rc<Cell<[Option<session::Input>; 2]>>,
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
    pub(crate) bytes: Bytes<'d>,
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
        prefix: bool,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.gates.receipts.record((receipt, prefix));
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
        let mut seen = self.gates.input.get();
        seen[0] = Some(input);
        if self.pending && seen[1].is_none() {
            seen[1] = Some(input);
        }
        self.gates.input.set(seen);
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
        payload: slot::Occupied<'_, Self::Send>,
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
        self.audit.faults.record(client::Error::Receive(error));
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
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (attempt, _, _, ready) = active.into_parts();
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
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Barrier<'d> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

pub struct Pending {
    head: Head,
    settlements: Rc<Cell<usize>>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Barrier<'d> {
    type Codec = Decode;
    type Pending = Pending;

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
        let Some(duplex) = self.mode.get() else {
            *input.parts().3 = flow::Pending::InputBlocked;
            return Ok(false);
        };
        if !input.next(work, duplex)? {
            return Ok(false);
        }
        let limit = input.limit();
        let (storage, state, _, pending) = input.parts();
        if duplex {
            let source = &mut storage.source;
            if source.as_ref().as_ptr() != self.bytes.suffix.get() {
                self.audit.faults.record(Switch(Error::Suffix {
                    actual: source.as_ref().as_ptr(),
                    expected: self.bytes.suffix.get(),
                }));
            }
            let Some(count) = NonZero::new(source.as_ref().len()) else {
                self.audit.faults.record(Switch(Error::EmptyDuplex));
                *pending = flow::Pending::InputBlocked;
                return Ok(false);
            };
            let selected = buffer::raw::Input::from(source)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                .map_err(receive::Failure::Input)?;
            let mut raw = self.bytes.raw.take();
            raw.extend_from_slice(selected.as_parts().0.as_ref());
            self.bytes.raw.set(raw);
            self.gates.duplex.hit();
            selected.commit();
            input.direct();
            return Ok(true);
        }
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
                selected.commit();
                let target = input.direct();
                self.pending = true;
                let pending = Pending {
                    head,
                    settlements: Rc::clone(&self.gates.settlements),
                };
                *target = match self.behavior {
                    Mode::Duplex | Mode::Yield => flow::Pending::Ready(pending),
                    Mode::Blocked => flow::Pending::Blocked(pending),
                };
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

    fn resume<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, target) = input.parts();
        let pending = match target {
            flow::Pending::Ready(pending) | flow::Pending::Blocked(pending) => pending,
            flow::Pending::Idle(_) | flow::Pending::InputReady | flow::Pending::InputBlocked => {
                return;
            }
        };
        pending.settlements.set(pending.settlements.get() + 1);
        match self.behavior {
            Mode::Duplex => {}
            Mode::Yield | Mode::Blocked => {
                let closing = matches!(close.status(), conn::CloseStatus::Closing(..));
                let held = self.gates.quarantine.hits();
                if !closing || held != 1 {
                    self.audit.faults.record(Switch(Error::Settlement {
                        closing,
                        quarantines: held,
                    }));
                }
                if pending.settlements.get() == 1 {
                    return;
                }
            }
        }
        self.pending = false;
        self.bytes.suffix.set(pending.head.suffix);
        self.mode.set(None);
        self.gates.head.hit();
        *target = flow::Pending::InputBlocked;
    }
}
