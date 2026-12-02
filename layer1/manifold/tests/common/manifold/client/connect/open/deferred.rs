use std::rc::Rc;

use dope_core::{
    driver::{
        self,
        route::Identity,
        schedule::{app::Work, ready},
    },
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, Application, connect, request, resume},
        attempt::{self, queue::mailbox},
        close, conn, open as opening,
    },
    network::{connection::egress, wire},
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{base::cell::region, buffer::storage::Shared};

use crate::common::{
    contract::Report,
    manifold::client::{
        connect::{Error, open::DeferredWire},
        error,
    },
};

pub struct Deferred {
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) gate: Gate,
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, DeferredWire, ID> for Deferred {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = connect::Full;
    type Failure = app::failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: dope_manifold::client::session::Input,
        _: &wire::Identity,
    ) {
        let ready = self.gate.hits();
        if ready != 1 {
            self.audit.faults.record(Error::Prepared(ready).into());
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(
        &mut self,
        _: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(cause));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn clear_recv(
        &self,
        _: conn::Id<'d, ID>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let ready = self.gate.hits();
        if ready != 1 {
            self.audit.faults.record(Error::Closed(ready).into());
        }
        egress::Cleared::Done
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let ready = self.gate.hits();
        if ready != 1 {
            self.audit.faults.record(Error::Drained(ready).into());
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> app::Owned<'w, 'd, DeferredWire, ID> for Deferred {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: wire::receive::Chunk<'w, 'd, DeferredWire>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.audit.faults.record(Error::Received.into());
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Connected<'w, 'd, DeferredWire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Deferred
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, _, _, _) = activation.into_parts();
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.gate.hit();
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Exhausted<'w, 'd, DeferredWire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Deferred
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(error::Error::Open(cause));
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Failed<'w, 'd, DeferredWire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Deferred
{
    fn failed(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(error::Error::Connect(cause));
    }
}
