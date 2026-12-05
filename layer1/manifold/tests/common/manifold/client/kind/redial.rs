use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, time::Duration};

use crate::common::manifold::client::{self, Case, Error::Kind, kind::Error};
use dope_core::driver::{
    self,
    route::KeyTag,
    schedule::{app::Work, ready},
};
use dope_manifold::{
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Capacity, Directive, LocalOrigin, Reason},
        conn::{self, open},
        session,
    },
    network::{
        conn::{egress, event},
        wire,
    },
};
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

pub const BACKOFF: Duration = Duration::from_millis(20);

#[derive(Clone, Copy)]
pub enum Mode {
    Reconnect,
    Permanent,
    Exhausted(open::Exhaustion),
}

pub struct Redial<'test> {
    pub(crate) kind: Mode,
    pub(crate) conn: LocalGateRef<'test>,
    pub(crate) begun: LocalGateRef<'test>,
    pub(crate) steps: LocalGateRef<'test>,
    pub(crate) closed: LocalGateRef<'test>,
    pub(crate) pending: Cell<bool>,
}

impl<'d, E> app::Prepare<'d, (), Shared> for &mut Case<Redial<'_>, E> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let pending = self.state.pending.get();
        let empty = out.queue.is_empty();
        if pending || !empty {
            self.audit
                .faults
                .record(Kind(Error::Flush { pending, empty }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, E> app::Application<'w, 'd, W> for Case<Redial<'_>, E> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Enabled;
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
    fn clear_recv(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.state.steps.hit();
        if self.state.steps.hits() == 1 {
            egress::Cleared::Retry
        } else {
            egress::Cleared::Done
        }
    }
    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.closed.hit();
        let closed = self.state.closed.hits();
        let conns = self.state.conn.hits();
        if closed > conns {
            self.audit
                .faults
                .record(Kind(Error::Closed { conns, closed }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, E> app::Requests<'w, 'd, W> for Case<Redial<'_>, E> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if self.state.pending.replace(false) {
            requests.close(match self.state.kind {
                Mode::Reconnect => Directive::reconnect(Reason::Local(LocalOrigin::ApiRequest)),
                Mode::Permanent => Directive::permanent(Reason::Local(LocalOrigin::ApiRequest)),
                Mode::Exhausted(open::Exhaustion::Identity) => {
                    Directive::cut_final(Reason::Capacity(Capacity::IdentityExhausted))
                }
                Mode::Exhausted(open::Exhaustion::Submission(error)) => {
                    Directive::cut_final(Reason::Receive(event::ParkError::Submit(error)))
                }
            });
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, E> app::Connected<'w, 'd, W> for Case<Redial<'_>, E> {
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.conn.hit();
        if self.state.conn.hits() == 1 {
            self.state.pending.set(true);
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W>
    for Case<Redial<'_>, (LocalGateRef<'_>, &Trace<(open::Exhaustion, u32, u32), 2>)>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let (notice, events) = self.exhaustion;
        events.record((error, self.state.conn.hits(), self.state.closed.hits()));
        notice.hit();
    }
}

impl client::Input for Redial<'_> {
    type Observation = ();

    fn quarantine(&self, _: Reason, _: &client::Report) {
        self.begun.hit();
    }
}
