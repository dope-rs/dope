use dope_manifold::app::{Maintain, Park};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use dope_manifold::network::wire::terminal;
use std::ops::ControlFlow;
use std::{cell::Cell, convert::Infallible, num::NonZero, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::transfer,
};
use dope_manifold::client::close::Request as _;
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Directive, LocalOrigin, Policy, Reason},
        conn::{self, open::Exhaustion},
        deadline,
        session::{
            self,
            response::{self, work},
        },
    },
    network::{conn::egress, wire},
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{
    base::cell::region,
    buffer::{self, resident, storage::Shared},
    mem::slot,
};

use crate::common::{
    contract::codec,
    manifold::client::{self, Error::Finish, Report, finish::Error},
};

pub const RESPONSE: &[u8] = b"REMOTE-BEFORE-EOF";
pub const AFTER_EOF: &[u8] = b"WRITE-AFTER-REMOTE-EOF";

#[derive(Clone, Copy, Debug)]
pub enum Action {
    Send,
    Close,
    Timeout,
}

pub struct Half {
    pub(crate) action: Action,
    pub(crate) progress: Progress,
    pub(crate) response: Option<Shared>,
    pub(crate) audit: Rc<Report>,
    pub(crate) conn: Gate,
    pub(crate) closed: Gate,
    pub(crate) input: Rc<Cell<Vec<u8>>>,
}

pub struct Progress {
    pub(crate) eof: bool,
    pub(crate) issued: bool,
    pub(crate) sent: bool,
    pub(crate) parked: Gate,
    pub(crate) release: Gate,
}

impl<'d> SendEvents<'d, Shared, KeyTag<0>> for &mut Half {
    fn sent(
        self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let conn = self.conn.hits();
        if !matches!(pending, egress::Pending::Absent) || conn != 1 {
            self.audit.faults.record(Finish(Error::HalfSent {
                connected: conn,
                pending: matches!(pending, egress::Pending::Present),
            }));
        }
        self.audit.record_sent();
        self.progress.sent = true;
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d> Maintain<'d> for &mut Half {
    fn park(self, _: Park<'_, '_, 'd>) {
        if matches!(self.action, Action::Send | Action::Close)
            && self.progress.eof
            && !self.progress.issued
        {
            self.progress.parked.hit();
        }
    }
}

impl<'d> app::Prepare<'d, Option<ready::Target<'d>>, Shared> for &mut Half {
    fn prepare(self, out: app::Output<'_, 'd, Option<ready::Target<'d>>, Shared>) {
        let conn = self.conn.hits();
        let closed = self.closed.hits();
        if conn != 1 || closed != 0 {
            self.audit.faults.record(Finish(Error::Flush {
                connected: conn,
                closed,
                empty: out.queue.is_empty(),
            }));
        }
        if !self.progress.eof || self.progress.issued || self.progress.release.hits() == 0 {
            return;
        }
        self.progress.issued = true;
        match self.response.take() {
            Some(response) => match out.queue.try_enqueue(out.driver.region_token(), response) {
                Ok(()) => {}
                Err(error) => {
                    self.audit
                        .faults
                        .record(client::Error::Enqueue(*error.error()));
                }
            },
            None => out
                .close
                .request(Directive::reconnect(Reason::Local(LocalOrigin::ApiRequest))),
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for Half {
    type ConnState = Option<ready::Target<'d>>;
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Requests = request::Disabled;
    type Send = Shared;

    fn eof(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: terminal::End,
    ) -> ControlFlow<()> {
        self.progress.eof = true;
        if let Some(target) = state {
            target.wake();
        }
        ControlFlow::Continue(())
    }

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self)
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &Self::ConnState,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if self.progress.eof
            && !self.progress.sent
            && let Some(target) = state
        {
            target.wake();
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn policy(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Policy {
        match self.action {
            Action::Timeout => Policy::Permanent,
            Action::Send | Action::Close => Policy::Reconnect,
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
        self.closed.hit();
        let conn = self.conn.hits();
        let closed = self.closed.hits();
        if closed > conn {
            self.audit.faults.record(Finish(Error::Epoch {
                connected: conn,
                closed,
            }));
        }
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        Some(self)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for Half {
    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        reason: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let conn = self.conn.hits();
        let closed = self.closed.hits();
        let issued = self.progress.issued;
        let sent = self.progress.sent;
        if conn != 1
            || closed != 0
            || match self.action {
                Action::Send => !issued || !sent || reason != Reason::Remote,
                Action::Close => !issued || reason != Reason::Local(LocalOrigin::ApiRequest),
                Action::Timeout => {
                    issued
                        || sent
                        || self.progress.eof
                        || self.progress.parked.hits() == 0
                        || reason != Reason::Timeout(deadline::Kind::Lifetime)
                }
            }
        {
            self.audit.faults.record(Finish(Error::HalfRetired {
                reason,
                connected: conn,
                closed,
                issued,
                sent,
                action: self.action,
            }));
        }
    }

    type Observation = ();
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
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, true)? {
            return Ok(false);
        }
        let (source, _, _, pending) = input.parts();
        let Some(count) = NonZero::new(source.as_ref().len()) else {
            *pending = response::raw::Pending::InputBlocked;
            return Ok(false);
        };
        let selected = buffer::raw::Input::from(source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
            .map_err(receive::Failure::Input)?;
        let mut received = self.input.take();
        if matches!(self.action, Action::Timeout) {
            received.clear();
        }
        received.extend_from_slice(selected.as_parts().0.as_ref());
        self.input.set(received);
        if matches!(self.action, Action::Timeout) {
            self.progress.parked.hit();
            drop(selected);
            *pending = response::raw::Pending::InputBlocked;
            return Ok(false);
        }
        selected.commit();
        input.direct();
        Ok(true)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        Ok(codec::Pending.poll_eof(input, work, close).is_ready())
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Half {
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, _, ready) = opened.into_parts();
        *state = Some(ready);
        self.conn.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for Half {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for Half {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}
