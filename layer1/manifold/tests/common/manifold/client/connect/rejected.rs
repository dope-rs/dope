use std::{cell::Cell, rc::Rc};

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
use dope_test::harness::signals::Gate;
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::manifold::client::{self, Report};

pub struct Rejected {
    pub(crate) audit: Rc<Report>,
    pub(crate) gate: Gate,
    pub(crate) scoped: Rc<Cell<u32>>,
}

impl Rejected {
    pub(crate) fn mark(&self) {
        self.scoped.set(self.scoped.get() + 1);
    }
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, wire::Identity, ID> for Rejected {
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
        self.mark();
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.mark();
    }

    fn cancel(
        &mut self,
        _: slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.mark();
    }

    fn io_fail(
        &mut self,
        _: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.mark();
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
        self.mark();
        egress::Cleared::Done
    }

    fn policy(
        &self,
        _: conn::Id<'d, ID>,
        _: &(),
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::Permanent
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.mark();
    }
}

impl<'w, 'd: 'w, ID: Identity> app::Owned<'w, 'd, wire::Identity, ID> for Rejected {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, wire::Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.mark();
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Connected<'w, 'd, wire::Identity, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Rejected
{
    fn register(
        &self,
        _: &conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>,
    ) -> app::Admission {
        self.gate.hit();
        app::Admission::Rejected(close::Directive::cut_final(close::Reason::Local(
            close::LocalOrigin::ResourceFailure,
        )))
    }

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
        self.mark();
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity>
    app::Exhausted<'w, 'd, wire::Identity, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Rejected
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
    app::Failed<'w, 'd, wire::Identity, ID, &'source mailbox::Domain<'d, Tcp, (), (), ID>>
    for Rejected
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
