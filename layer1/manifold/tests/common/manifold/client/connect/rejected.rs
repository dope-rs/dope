use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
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
        close,
        conn::{self, open},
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

impl<'d, ID: Identity + 'd> SendEvents<'d, Shared, ID> for &mut Rejected {
    fn sent(
        self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.mark();
    }

    fn cancel(self, _: slot::Occupied<'_, Shared>, _: &mut region::Token<region::Identity<'d, 1>>) {
        self.mark();
    }
}

impl<'d, ID: Identity + 'd> app::Prepare<'d, (), Shared, ID> for &mut Rejected {
    fn prepare(self, _: app::Output<'_, 'd, (), Shared, ID>) {
        self.mark();
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd> Application<'w, 'd, wire::Identity, ID> for Rejected {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = connect::Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send, ID>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self)
    }

    fn io_fail(
        &mut self,
        _: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.mark();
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
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.mark();
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd> app::Owned<'w, 'd, wire::Identity, ID> for Rejected {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, wire::Identity>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.mark();
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: Identity + 'd>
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
        _: Queue<'_, 'd, Shared>,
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

impl<'source, 'w, 'd: 'w, ID: Identity + 'd>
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

impl<'source, 'w, 'd: 'w, ID: Identity + 'd>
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
