use std::{cell::Cell, num::NonZero, rc::Rc};

use dope_core::{
    driver::{route::KeyTag, schedule::ready},
    io::{socket, transfer},
};
use dope_manifold::{
    app::Park,
    client::{
        app::{self, admit::Automatic, connect::Full, failure::Observed, request},
        attempt,
        close::{Directive, LocalOrigin, Policy, Reason},
        conn, deadline,
        session::{
            self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready,
            turns,
        },
    },
};
use dope_manifold::network::connection::egress;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::base::cell::region;
use o3::buffer::{self, hold, resident};
use o3::buffer::storage::Shared;

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        error::{self, Error::Finish},
        finish::Error,
        },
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

impl<'d> Session<'d> for PendingSession<Half> {
    type Codec = codec::Pending;
    type Connect = Full;
    type ConnState = Option<ready::Target<'d>>;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;
    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn mode(&self, _: conn::Id<'d, KeyTag<0>>, _: &Self::ConnState) -> session::ReceiveMode {
        if matches!(self.action, Action::Timeout) && self.progress.parked.hits() != 0 {
            session::ReceiveMode::Paused
        } else {
            session::ReceiveMode::Duplex
        }
    }

    fn duplex<R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume>(
        &mut self,
        source: &mut R,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> session::Duplex {
        let Some(count) = NonZero::new(source.as_ref().len()) else {
            return session::Duplex::Blocked;
        };
        let input = match buffer::Input::from(source)
            .try_prefix::<{ transfer::MAX_BYTES as u32 }>(0, count)
        {
            Ok(input) => input,
            Err(cause) => return session::Duplex::Failed(cause),
        };
        let bytes = input.as_slice();
        let mut received = self.input.take();
        received.extend_from_slice(bytes);
        self.input.set(received);
        if matches!(self.action, Action::Timeout) {
            self.progress.parked.hit();
            return session::Duplex::Blocked;
        }
        input.commit();
        session::Duplex::Consumed
    }

    fn eof(
        &mut self,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> app::Eof {
        let target = context.wake_target();
        *context.state = Some(target);
        self.progress.eof = true;
        target.wake();
        app::Eof::Retain
    }
}

impl<'d> Output<'d> for PendingSession<Half> {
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
        let conn = self.conn.hits();
        let closed = self.closed.hits();
        if conn != 1 || closed != 0 {
            self.audit.faults.record(Finish(Error::Flush {
                connected: conn,
                closed,
                empty: context.sink.is_empty(),
            }));
        }
        if !self.progress.eof || self.progress.issued || self.progress.release.hits() == 0 {
            return;
        }
        self.progress.issued = true;
        match self.response.take() {
            Some(response) => {
                let parts = context.parts();
                match parts
                    .sink
                    .try_enqueue(parts.driver.region_token(), response)
                {
                    Ok(()) => {}
                    Err(error) => {
                        self.audit
                            .faults
                            .record(error::Error::Enqueue(*error.error()));
                    }
                }
            }
            None => context.request(Directive::reconnect(Reason::Local(LocalOrigin::ApiRequest))),
        }
    }

    fn sent(
        &mut self,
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
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d> session::Connected<'d> for PendingSession<Half> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.conn.hit();
    }
}

impl AsRef<Report> for Half {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<Half> {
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
                        || self.progress.parked.hits() != 1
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

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &Self::ConnState,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if let (Some(target), false) = (state, self.progress.sent) {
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

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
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
}

impl<'d> Scheduling<'d> for PendingSession<Half> {
    fn park(&mut self, _: &mut Park<'_, '_, 'd>) {
        if matches!(self.action, Action::Send | Action::Close)
            && self.progress.eof
            && !self.progress.issued
        {
            self.progress.parked.hit();
        }
    }
}
impl<'d> Target<'d, KeyTag<0>, 1> for PendingSession<Half> {}
