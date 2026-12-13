use crate::common::{manifold::client::Case, scenario::case::Connector};
use dope_manifold::client::{Destination, app::SendEvents};
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{
    cell::{Cell, RefCell},
    net::Ipv4Addr,
    num::NonZero,
    rc::Rc,
    task::Poll,
    time::Duration,
};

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
    GUARD,
    observe::Trace,
    peer,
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

impl Barrier<'_> {
    pub fn try_listen<'a>() -> Result<(peer::TcpAcceptor<'a>, Connector<1>), peer::Error> {
        let listener = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into())?;
        let setup = Connector::new(
            listener.local_addr()?,
            Duration::from_millis(10),
            Duration::from_millis(100),
        );
        Ok((listener, setup))
    }

    pub fn try_accept<'a>(
        listener: &peer::TcpAcceptor<'a>,
    ) -> Result<peer::Stream<'a>, peer::Error> {
        let stream = listener.accept_in(Some(GUARD))?;
        stream.set_nodelay(true)?;
        stream.read_wait(Some(GUARD))?;
        stream.write_wait(Some(GUARD))?;
        Ok(stream)
    }
}

#[derive(Default)]
pub(crate) struct Output<'d, I> {
    pub(crate) target: Cell<Option<ready::Target<'d>>>,
    pub(crate) input: Cell<I>,
}

#[derive(Default)]
pub struct Gates<'d> {
    pub(crate) mode: Cell<Option<bool>>,
    pub(crate) raw: RefCell<Vec<u8>>,
    pub(crate) output: Output<'d, [Option<session::Input>; 2]>,
    pub(crate) receipts: Trace<(u32, bool), 2>,
    pub(crate) head: signals::Gate,
    pub(crate) duplex: signals::Gate,
    pub(crate) quarantine: signals::Gate,
    pub(crate) retired: signals::Gate,
}

pub struct Barrier<'d> {
    pub(crate) decode: Decode,
    pub(crate) attempt: Cell<Option<attempt::Id<'d, KeyTag<0>>>>,
    pub(crate) suffix: *const u8,
    pub(crate) expected: &'d [u8],
    pub(crate) settlements: Rc<Cell<usize>>,
    pub(crate) gates: Rc<Gates<'d>>,
    pub(crate) behavior: Mode,
    pub(crate) pending: bool,
}

impl<'d> app::Prepare<'d, (), Shared> for &mut Case<Barrier<'d>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let mut seen = self.state.gates.output.input.get();
        seen[0] = Some(out.input);
        if self.state.pending && seen[1].is_none() {
            seen[1] = Some(out.input);
        }
        self.state.gates.output.input.set(seen);
        self.audit
            .prepared(self.state.attempt.get().is_some(), &out.queue);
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
        let bytes = self.state.gates.raw.borrow();
        let settled = self.state.settlements.get();
        if match self.state.behavior {
            Mode::Duplex => bytes.as_slice() != self.state.expected,
            Mode::Yield | Mode::Blocked => !bytes.is_empty() || settled != 2,
        } {
            self.audit.faults.record(Switch(Error::Retired {
                bytes: bytes.clone(),
                settlements: settled,
            }));
        }
        self.state.gates.retired.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Barrier<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.state.attempt.set(Some(active.completion().id()));
        self.state.gates.output.target.set(Some(active.ready()));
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
        if self.state.attempt.get() != Some(active.completion().id()) {
            self.audit.faults.record(Switch(Error::AttemptMismatch));
        }
        self.audit
            .connected(self.state.gates.output.target.get(), active.ready());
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
    fn received<const FRESH: bool>(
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
        let mode = self.state.gates.mode.get();
        let framed = mode == Some(false);
        let duplex = mode == Some(true);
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
        _: Destination<'_, 'd, Shared>,
        _: &resident::Budget<'d, crate::common::Path>,
        work: &mut A,
        close: &conn::Closing,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        let Some(duplex) = self.state.gates.mode.get() else {
            *input.parts().3 = response::Pending::InputBlocked;
            return Ok(false);
        };
        if !input.next(work, duplex)? {
            return Ok(false);
        }
        let limit = input.limit();
        let (storage, state, _, pending) = input.parts();
        if duplex {
            let source = &mut storage.source;
            if source.as_ref().as_ptr() != self.state.suffix {
                self.audit.faults.record(Switch(Error::Suffix {
                    actual: source.as_ref().as_ptr(),
                    expected: self.state.suffix,
                }));
            }
            let Some(count) = NonZero::new(source.as_ref().len()) else {
                self.audit.faults.record(Switch(Error::EmptyDuplex));
                *pending = response::Pending::InputBlocked;
                return Ok(false);
            };
            let selected = buffer::raw::Input::from(source)
                .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
                .map_err(receive::Failure::Input)?;
            self.state
                .gates
                .raw
                .borrow_mut()
                .extend_from_slice(selected.as_parts().0.as_ref());
            self.state.gates.duplex.hit();
            selected.commit();
            input.direct();
            return Ok(true);
        }
        let (head, selected) = match self.state.decode.decode(storage, state, limit) {
            Ok(parsed) => parsed,
            Err(partial) => return partial.resume(input, close, &self.audit),
        };
        selected.commit();
        let target = input.direct();
        self.state.pending = true;
        let pending = Pending {
            head,
            settlements: Rc::clone(&self.state.settlements),
        };
        let poll = match self.state.behavior {
            Mode::Duplex | Mode::Yield => Poll::Ready(()),
            Mode::Blocked => Poll::Pending,
        };
        *target = response::Pending::Value(poll, pending);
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

impl<'d> response::Resume<'d, Case<Barrier<'d>>, (), KeyTag<0>> for Pending {
    fn resume<A: work::Admission>(
        mut pending: response::Ready<'_, Self>,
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
        app.state.suffix = current.head.suffix;
        app.state.gates.mode.set(None);
        app.state.gates.head.hit();
        *pending.take().1 = response::Pending::InputBlocked;
    }
}
