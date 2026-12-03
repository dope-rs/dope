use std::rc::Rc;

use dope_core::driver::{
    self,
    route::Identity,
    schedule::{app::Work, ready},
};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, Application, connect, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close, conn, open, session,
    },
    network::{
        conn::egress,
        wire::{self, receive::Chunk},
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::manifold::client::{
    self, Report,
    connect::{Error, open::DeferredWire},
};

pub struct Deferred {
    pub(crate) audit: Rc<Report>,
    pub(crate) gate: Gate,
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, DeferredWire, ID> for Deferred {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = connect::Full;
    type Failure = Observed;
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
        _: session::Input,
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
        _: slot::Occupied<'_, Shared>,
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
        self.audit.faults.record(client::Error::Receive(cause));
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
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, DeferredWire>,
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
        opened: conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, _, _) = opened.into_parts();
        match key.try_settle(()) {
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
        key: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(client::Error::Open(cause));
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Failed<'w, 'd, DeferredWire, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Deferred
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match key.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.audit.faults.record(client::Error::Connect(cause));
    }
}
