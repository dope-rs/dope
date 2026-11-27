use std::{cell::Cell, num::NonZero, rc::Rc};

use dope_core::{
    driver::{route::KeyTag, schedule::ready},
    io::{socket, transfer},
};
use dope_manifold::client::{
    app::{self, admit::Registered, connect::Full, failure::Observed, request},
    attempt, close, conn,
    session::{
        self, Duplex, Output, Parser, ReceiveMode, Resume, Retirement, Scheduling, Session,
        Target,
        app::{admit, drain::Ready},
        codec,
        response::{self, work},
        turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_test::harness::{
    observe::Trace,
    signals::{self, Progress as _},
};
use o3::{
    base::{cell::region},
    buffer::{self, hold, resident, storage::Shared},
};

use crate::common::scenario::case::Value;
use crate::common::{
    manifold::client::{
        Report,
        error::{self, Error::Switch},
        switch::{
            Error,
            decode::{self, Decode, Head},
        },
    },
};

pub struct Pending {
    head: Head,
    settlements: Rc<Cell<usize>>,
}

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
    pub(crate) mode: Rc<Cell<ReceiveMode>>,
    pub(crate) bytes: Bytes,
    pub(crate) gates: Gates<'d>,
    pub(crate) behavior: Mode,
    pub(crate) pending: bool,
}

impl<'d> Session<'d> for Value<Barrier<'d>> {
    type Codec = Decode;
    type Connect = Full;
    type Requests = request::Disabled;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = u32;
    type Send = Shared;

    fn codec(&self) -> &Decode {
        &self.decode
    }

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
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.gates.receipts.record((receipt, has_prefix));
    }

    fn mode(&self, _: conn::Id<'d, KeyTag<0>>, _: &()) -> ReceiveMode {
        self.mode.get()
    }

    fn duplex<R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume>(
        &mut self,
        source: &mut R,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> Duplex {
        if source.as_ref().as_ptr() != self.bytes.suffix.get() {
            self.audit.faults.record(Switch(Error::Suffix {
                actual: source.as_ref().as_ptr(),
                expected: self.bytes.suffix.get(),
            }));
        }
        let Some(count) = NonZero::new(source.as_ref().len()) else {
            self.audit.faults.record(Switch(Error::EmptyDuplex));
            return Duplex::Blocked;
        };
        let input = match buffer::Input::from(source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(input) => input,
            Err(cause) => return Duplex::Failed(cause),
        };
        let mut raw = self.bytes.raw.take();
        raw.extend_from_slice(input.as_slice());
        self.bytes.raw.set(raw);
        self.gates.duplex.hit();
        input.commit();
        Duplex::Consumed
    }
}

impl<'d> Parser<'d> for Value<Barrier<'d>> {
    type Response = response::Resume<Head, Pending>;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<response::Delivery<Head>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (storage, state) = input.parts();
            self.decode
                .decode(storage, state, limit, |result| self.deliver(result))
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            let input = input.parts();
            self.decode.finish(input, &self.audit)
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl Barrier<'_> {
    fn deliver(&self, result: Result<Head, decode::Error>) -> response::Delivery<Head> {
        match result {
            Ok(head) => response::Delivery::Prepared(head),
            Err(cause) => {
                self.audit.faults.record(error::Error::Decode(cause));
                response::Delivery::Committed
            }
        }
    }
}

impl<'d> Resume<'d, Head, Pending> for Value<Barrier<'d>> {
    fn commit<A: work::Admission>(
        &mut self,
        item: response::Committed<Head>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<Pending> {
        self.pending = true;
        let pending = Pending {
            head: item.into_inner(),
            settlements: Rc::clone(&self.gates.settlements),
        };
        match self.behavior {
            Mode::Duplex | Mode::Yield => response::Settlement::Yield(pending),
            Mode::Blocked => response::Settlement::Blocked(pending),
        }
    }

    fn settle<A: work::Admission>(
        &mut self,
        item: response::Item<Pending>,
        _: &mut A,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<Pending> {
        let pending = item.into_inner();
        pending.settlements.set(pending.settlements.get() + 1);
        match self.behavior {
            Mode::Duplex => {}
            Mode::Yield | Mode::Blocked => {
                let closing = matches!(context.close_status(), conn::CloseStatus::Closing(..));
                let held = self.gates.quarantine.hits();
                if !closing || held != 1 {
                    self.audit.faults.record(Switch(Error::Settlement {
                        closing,
                        quarantines: held,
                    }));
                }
                if pending.settlements.get() == 1 {
                    return response::Settlement::Yield(pending);
                }
            }
        }
        self.pending = false;
        self.bytes.suffix.set(pending.head.suffix);
        self.mode.set(ReceiveMode::Paused);
        self.gates.head.hit();
        response::Settlement::Ready
    }
}

impl<'d> Output<'d> for Value<Barrier<'d>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        input: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        self.gates.input.set(Some(input));
        if self.pending && self.gates.pending_input.get().is_none() {
            self.gates.pending_input.set(Some(input));
        }
        if self.attempt.get().is_none() {
            self.audit.faults.record(Switch(Error::Unregistered));
        }
        if !context.sink.is_empty() {
            self.audit.faults.record(Switch(Error::PendingOutput));
        }
        if self.pending && matches!(self.behavior, Mode::Yield | Mode::Blocked) {
            context.request(close::Directive::cut_final(close::Reason::Protocol));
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
}

impl<'d> admit::Register<'d> for Value<Barrier<'d>> {
    fn register(&self, active: &conn::Activation<'_, 'd, KeyTag<0>>) -> app::Admission {
        self.attempt.set(Some(active.attempt()));
        self.gates.target.set(Some(active.ready()));
        app::Admission::Attached
    }
}

impl<'d> session::Connected<'d> for Value<Barrier<'d>> {
    type Activation = Registered;

    fn connect(
        &mut self,
        attempt: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        ctx: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        if self.attempt.get() != Some(attempt.id()) {
            self.audit.faults.record(Switch(Error::AttemptMismatch));
        }
        if self.gates.target.get() != Some(ctx.ready) {
            self.audit.faults.record(Switch(Error::TargetMismatch));
        }
    }
}

impl AsRef<Report> for Barrier<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for Value<Barrier<'d>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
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
        let framed = self.mode.get() == ReceiveMode::Framed;
        let duplex = self.mode.get() == ReceiveMode::Duplex;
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

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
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

impl<'d> Scheduling<'d> for Value<Barrier<'d>> {}
impl<'d> Target<'d, KeyTag<0>, 1> for Value<Barrier<'d>> {}
