use std::{cell::Cell, convert::Infallible, rc::Rc, time::Duration};

use crate::common::{
    contract::{Report, codec},
    manifold::client::{
        error::{self, Error::Kind},
        kind::Error,
    },
};
use dope_core::{
    driver::{
        self,
        route::KeyTag,
        schedule::{self, ready},
    },
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Capacity, Directive, LocalOrigin, Reason},
        conn, open as opening,
        session::{self, response::work},
    },
    network::{
        connection::{egress, event},
        wire,
    },
};
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

pub type Exhaustion = (opening::Exhaustion, u32, u32);

pub const BACKOFF: Duration = Duration::from_millis(20);

#[derive(Clone, Copy)]
pub enum Mode {
    Reconnect,
    Permanent,
    Exhausted(opening::Exhaustion),
}

pub struct Redial<'test> {
    pub(crate) audit: Rc<Report<error::Error, 16>>,

    pub(crate) kind: Mode,
    pub(crate) conn: LocalGateRef<'test>,
    pub(crate) begun: LocalGateRef<'test>,
    pub(crate) steps: LocalGateRef<'test>,
    pub(crate) closed: LocalGateRef<'test>,
    pub(crate) exhausted: Option<(LocalGateRef<'test>, &'test Trace<Exhaustion, 2>)>,
    pub(crate) pending: Cell<bool>,
}

impl<'w, 'd: 'w, 'test, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Redial<'test> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Enabled;
    type Send = Shared;
    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        let pending = self.pending.get();
        let empty = sink.is_empty();
        if pending || !empty {
            self.audit
                .faults
                .record(Kind(Error::Flush { pending, empty }));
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
        self.audit.faults.record(error::Error::Receive(error));
    }
    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.begun.hit();
    }
    fn clear_recv(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: Reason,
        _: schedule::app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.steps.hit();
        if self.steps.hits() == 1 {
            egress::Cleared::Retry
        } else {
            egress::Cleared::Done
        }
    }
    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.closed.hit();
        let closed = self.closed.hits();
        let conns = self.conn.hits();
        if closed > conns {
            self.audit
                .faults
                .record(Kind(Error::Closed { conns, closed }));
        }
    }
}

impl<'w, 'd: 'w, 'test, W: wire::Spec + 'd> app::Requests<'w, 'd, W> for Redial<'test> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if self.pending.replace(false) {
            requests.close(match self.kind {
                Mode::Reconnect => Directive::reconnect(Reason::Local(LocalOrigin::ApiRequest)),
                Mode::Permanent => Directive::permanent(Reason::Local(LocalOrigin::ApiRequest)),
                Mode::Exhausted(opening::Exhaustion::Identity) => {
                    Directive::cut_final(Reason::Capacity(Capacity::IdentityExhausted))
                }
                Mode::Exhausted(opening::Exhaustion::Submission(error)) => {
                    Directive::cut_final(Reason::Receive(event::ParkError::Submit(error)))
                }
            });
        }
    }
}

impl<'w, 'd: 'w, 'test, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Redial<'test> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.conn.hit();
        if self.conn.hits() == 1 {
            self.pending.set(true);
        }
    }
}

impl<'w, 'd: 'w, 'test, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Redial<'test> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(error));
    }
}

impl<'w, 'd: 'w, 'test, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Redial<'test> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        if let Some((notice, events)) = self.exhausted {
            events.record((error, self.conn.hits(), self.closed.hits()));
            notice.hit();
        } else {
            self.audit.faults.record(error::Error::Exhaust(error));
        }
    }
}

impl<'w, 'd: 'w, 'test, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Redial<'test> {
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, false)? {
            return Ok(false);
        }
        let next = input.wait(None);
        input.direct();
        next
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
        if !input.parts().0.as_ref().is_empty() {
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}
