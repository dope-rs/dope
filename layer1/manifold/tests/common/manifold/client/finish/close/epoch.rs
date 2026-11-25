use std::rc::Rc;

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::{admit::Automatic, connect::Full, failure::Observed, request},
    attempt,
    close::{LocalOrigin, Reason},
    conn,
    session::{self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready, turns},
};
use dope_manifold::network::connection::egress;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::base::cell::region;
use o3::buffer::storage::Shared;

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        error::{self, Error::Finish},
        finish::{Error, shutdown::CONNECTIONS},
        },
};

pub struct Epoch<const SHUTDOWN: bool = false> {
    pub(crate) audit: Rc<Report>,

    pub(crate) conn: Gate,
    pub(crate) closed: Gate,
}

impl<'d, const SHUTDOWN: bool> Session<'d> for PendingSession<Epoch<SHUTDOWN>> {
    type Codec = codec::Pending;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;
    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }
}

impl<'d, const SHUTDOWN: bool> Output<'d> for PendingSession<Epoch<SHUTDOWN>> {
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
        if !context.sink.is_empty() {
            self.audit.faults.record(Finish(Error::Flush {
                connected: self.conn.hits(),
                closed: self.closed.hits(),
                empty: false,
            }));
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

impl<'d, const SHUTDOWN: bool> session::Connected<'d> for PendingSession<Epoch<SHUTDOWN>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, (), Shared>,
    ) {
        self.conn.hit();
    }
}

impl<const SHUTDOWN: bool> AsRef<Report> for Epoch<SHUTDOWN> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d, const SHUTDOWN: bool> Retirement<'d> for PendingSession<Epoch<SHUTDOWN>> {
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
        reason: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let conn = self.conn.hits();
        if SHUTDOWN {
            if reason != Reason::Local(LocalOrigin::RuntimeShutdown) || conn != CONNECTIONS as u32 {
                self.audit.faults.record(Finish(Error::ShutdownRetired {
                    reason,
                    connected: conn,
                }));
            }
            return;
        }
        let closed = self.closed.hits();
        if conn <= closed {
            self.audit.faults.record(Finish(Error::Epoch {
                connected: conn,
                closed,
            }));
        }
    }

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, (), KeyTag<0>, Self>) {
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

impl<'d> Scheduling<'d> for PendingSession<Epoch> {}
impl<'d> Scheduling<'d> for PendingSession<Epoch<true>> {
    fn shutdown(&mut self) {
        let conn = self.conn.hits();
        let closed = self.closed.hits();
        if conn != CONNECTIONS as u32 || closed != 0 {
            self.audit.faults.record(Finish(Error::Shutdown {
                connected: conn,
                closed,
            }));
        }
    }
}

impl<'d> Target<'d, KeyTag<0>, 2> for PendingSession<Epoch> {}
impl<'d> Target<'d, KeyTag<0>, CONNECTIONS> for PendingSession<Epoch<true>> {}
