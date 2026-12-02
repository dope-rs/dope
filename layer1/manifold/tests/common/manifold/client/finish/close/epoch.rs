use std::{convert::Infallible, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, LocalOrigin, Reason},
        conn,
        session::{self, response::work},
    },
    network::{connection::egress, wire},
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
};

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

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> app::Application<'w, 'd, W>
    for Epoch<SHUTDOWN>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        queue: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if !queue.is_empty() {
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
        payload: o3::mem::slot::Occupied<'_, Shared>,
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

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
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

    fn shutdown(&mut self) {
        if SHUTDOWN {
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
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> app::Connected<'w, 'd, W>
    for Epoch<SHUTDOWN>
{
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.conn.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> app::Failed<'w, 'd, W>
    for Epoch<SHUTDOWN>
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> app::Exhausted<'w, 'd, W>
    for Epoch<SHUTDOWN>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: dope_manifold::client::open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> session::Parser<'w, 'd, W>
    for Epoch<SHUTDOWN>
{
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
