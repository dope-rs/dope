use std::{cell::Cell, rc::Rc, time::Duration};

use dope_core::{driver, driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::{Capacity, Directive, LocalOrigin, Reason},
    conn,
    session::{
        self, Output, Retirement, Scheduling, Session, Target,
        app::{drain::Ready, request::Source},
        turns,
    },
};
use dope_manifold::network::connection::{egress, event};
use dope_manifold::network::connection::pool::change::opening;
use dope_manifold::network::wire;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::{cell::region},
    buffer::storage::Shared,
};

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::{Report, codec},
    manifold::client::{
        error::{self, Error::Kind},
        kind::Error,
    },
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

impl<'d, 'test> Session<'d> for PendingSession<Redial<'test>> {
    type Codec = codec::Pending;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Enabled;
    type Send = Shared;
    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }
}

impl<'d, 'test> Output<'d> for PendingSession<Redial<'test>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        let pending = self.pending.get();
        let empty = context.sink.is_empty();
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
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d, 'test> Source<'d> for PendingSession<Redial<'test>> {
    fn drain<'w, 'turn, W: wire::Spec + 'd>(
        &self,
        turn: &mut request::Turn<
            'turn,
            'd,
            session::Connection<'w, 'd, KeyTag<0>, Self, W>,
            Self::Send,
        >,
    ) where
        'd: 'w,
    {
        if self.pending.replace(false) {
            turn.close(match self.kind {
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

impl<'d, 'test> session::Connected<'d> for PendingSession<Redial<'test>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.conn.hit();
        if self.conn.hits() == 1 {
            self.pending.set(true);
        }
    }
}

impl<'d, 'test> session::Failed<'d> for PendingSession<Redial<'test>> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: attempt::ConnectFault,
        _: &mut driver::Context<'_, 'd>,
    ) {
        self.audit.faults.record(error::Error::Connect(error));
    }
}

impl<'d, 'test> session::Exhausted<'d> for PendingSession<Redial<'test>> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
    ) {
        if let Some((notice, events)) = self.exhausted {
            events.record((error, self.conn.hits(), self.closed.hits()));
            notice.hit();
        } else {
            self.audit.faults.record(error::Error::Exhaust(error));
        }
    }
}

impl<'d, 'test> Retirement<'d> for PendingSession<Redial<'test>> {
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
        _: &mut Self::ConnState,
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.begun.hit();
    }

    fn clear_recv<'turn>(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: Reason,
        _: &mut turns::Retirement<'_, 'turn, 'd>,
    ) -> egress::Cleared {
        self.steps.hit();
        if self.steps.hits() == 1 {
            egress::Cleared::Retry
        } else {
            egress::Cleared::Done
        }
    }

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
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

impl<'d, 'test> Scheduling<'d> for PendingSession<Redial<'test>> {}
impl<'d, 'test, const N: usize> Target<'d, KeyTag<0>, N> for PendingSession<Redial<'test>> {}
