use crate::common::manifold::client::Case;
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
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
        attempt, close,
        conn::{self},
        session::{
            self,
            response::{self, work},
        },
    },
    network::wire,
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
    pub(crate) decode: Decode,
    pub(crate) attempt: Cell<Option<attempt::Id<'d, KeyTag<0>>>>,
    pub(crate) mode: Rc<Cell<Option<bool>>>,
    pub(crate) bytes: Bytes<'d>,
    pub(crate) gates: Gates<'d>,
    pub(crate) behavior: Mode,
    pub(crate) pending: bool,
}

impl<'d> app::Prepare<'d, (), Shared> for &mut Case<Barrier<'d>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let mut seen = self.state.gates.input.get();
        seen[0] = Some(out.input);
        if self.state.pending && seen[1].is_none() {
            seen[1] = Some(out.input);
        }
        self.state.gates.input.set(seen);
        if self.state.attempt.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !out.queue.is_empty() {
            self.audit.faults.record(Switch(Error::PendingOutput));
        }
        if self.state.pending && matches!(self.state.behavior, Mode::Yield | Mode::Blocked) {
            out.close
                .request(close::Directive::cut_final(close::Reason::Protocol));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Case<Barrier<'d>> {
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
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        if self.state.attempt.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        let bytes = self.state.bytes.snapshot();
        let settled = self.state.gates.settlements.get();
        if match self.state.behavior {
            Mode::Duplex => bytes.as_slice() != self.state.bytes.expected,
            Mode::Yield | Mode::Blocked => !bytes.is_empty() || settled != 2,
        } {
            self.audit.faults.record(Switch(Error::Retired {
                bytes,
                settlements: settled,
            }));
        }
        self.state.gates.retired.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Barrier<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.state.attempt.set(Some(active.attempt()));
        self.state.gates.target.set(Some(active.ready()));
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
        let (attempt, _, _, ready) = active.into_parts();
        if self.state.attempt.get() != Some(attempt.id()) {
            self.audit.faults.record(Switch(Error::AttemptMismatch));
        }
        if self.state.gates.target.get() != Some(ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}

pub struct Pending {
    head: Head,
    settlements: Rc<Cell<usize>>,
}

impl<'d> session::Observation<'d, Self, ()> for Case<Barrier<'d>> {
    type Receipt = u32;

    fn receipt(
        app: &Self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: &region::Token<region::Identity<'d>>,
    ) -> u32 {
        app.state.decode.prefix.hits()
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Case<Barrier<'d>> {
    fn received(
        &mut self,
        receipt: u32,
        prefix: bool,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        self.state.gates.receipts.record((receipt, prefix));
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
        let framed = self.state.mode.get() == Some(false);
        let duplex = self.state.mode.get() == Some(true);
        if match self.state.behavior {
            Mode::Duplex => !duplex,
            Mode::Yield | Mode::Blocked => !framed || !self.state.pending,
        } {
            self.audit.faults.record(Switch(Error::Mode {
                actual: self.state.behavior,
                framed,
                duplex,
                pending: self.state.pending,
            }));
        }
        self.state.gates.quarantine.hit();
    }

    type Observation = Self;
    type Codec = Decode;
    type Pending = Pending;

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
        let Some(duplex) = self.state.mode.get() else {
            *input.parts().3 = response::raw::Pending::InputBlocked;
            return Ok(false);
        };
        if !input.next(work, duplex)? {
            return Ok(false);
        }
        let limit = input.limit();
        let (storage, state, _, pending) = input.parts();
        if duplex {
            let source = &mut storage.source;
            if source.as_ref().as_ptr() != self.state.bytes.suffix.get() {
                self.audit.faults.record(Switch(Error::Suffix {
                    actual: source.as_ref().as_ptr(),
                    expected: self.state.bytes.suffix.get(),
                }));
            }
            let Some(count) = NonZero::new(source.as_ref().len()) else {
                self.audit.faults.record(Switch(Error::EmptyDuplex));
                *pending = response::raw::Pending::InputBlocked;
                return Ok(false);
            };
            let selected = buffer::raw::Input::from(source)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                .map_err(receive::Failure::Input)?;
            let mut raw = self.state.bytes.raw.take();
            raw.extend_from_slice(selected.as_parts().0.as_ref());
            self.state.bytes.raw.set(raw);
            self.state.gates.duplex.hit();
            selected.commit();
            input.direct();
            return Ok(true);
        }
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
                selected.commit();
                let target = input.direct();
                self.state.pending = true;
                let pending = Pending {
                    head,
                    settlements: Rc::clone(&self.state.gates.settlements),
                };
                *target = match self.state.behavior {
                    Mode::Duplex | Mode::Yield => response::raw::Pending::Ready(pending),
                    Mode::Blocked => response::raw::Pending::Blocked(pending),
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

impl<'d> response::Resume<'d, Case<Barrier<'d>>, (), KeyTag<0>> for Pending {
    fn resume<A: work::Admission>(
        mut pending: response::raw::Ready<'_, Self>,
        app: &mut Case<Barrier<'d>>,
        _: &mut (),
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut A,
        close: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        let current = pending.get_mut();
        current.settlements.set(current.settlements.get() + 1);
        match app.state.behavior {
            Mode::Duplex => {}
            Mode::Yield | Mode::Blocked => {
                let closing = matches!(close.status(), conn::CloseStatus::Closing(..));
                let held = app.state.gates.quarantine.hits();
                if !closing || held != 1 {
                    app.audit.faults.record(Switch(Error::Settlement {
                        closing,
                        quarantines: held,
                    }));
                }
                if current.settlements.get() == 1 {
                    return;
                }
            }
        }
        app.state.pending = false;
        app.state.bytes.suffix.set(current.head.suffix);
        app.state.mode.set(None);
        app.state.gates.head.hit();
        pending.input();
    }
}
