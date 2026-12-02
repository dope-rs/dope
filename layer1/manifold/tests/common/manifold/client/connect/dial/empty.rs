use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{
        self,
        route::KeyTag,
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
use dope_test::harness::observe;
use o3::{base::cell::region, buffer::storage::Shared};

use crate::common::{contract::Report, manifold::client::error};

pub struct Empty {
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) trace: Rc<Trace>,
}

#[derive(Default)]
pub struct Trace {
    pub(crate) admitted: Cell<usize>,
    pub(crate) connected: Cell<usize>,
    pub(crate) failed: observe::Trace<attempt::ConnectFault, 16>,
    pub(crate) prepared: Cell<usize>,
    pub(crate) closed: Cell<usize>,
    pub(crate) drained: Cell<usize>,
    pub(crate) reason: Cell<Option<close::Reason>>,
}

impl<'w, 'd: 'w> Application<'w, 'd, wire::Identity, KeyTag<0>> for Empty {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = connect::Full;
    type Failure = app::failure::Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: dope_manifold::client::session::Input,
        _: &wire::Identity,
    ) {
        self.trace.prepared.set(self.trace.prepared.get() + 1);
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
        _: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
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
        _: conn::Id<'d, KeyTag<0>>,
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
        _: conn::Id<'d, KeyTag<0>>,
        reason: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.trace.closed.set(self.trace.closed.get() + 1);
        if self.trace.reason.get().is_none() {
            self.trace.reason.set(Some(reason));
        }
        egress::Cleared::Done
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.trace.drained.set(self.trace.drained.get() + 1);
    }
}

impl<'w, 'd: 'w> app::Owned<'w, 'd, wire::Identity, KeyTag<0>> for Empty {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: wire::receive::Chunk<'w, 'd, wire::Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w>
    app::Connected<
        'w,
        'd,
        wire::Identity,
        KeyTag<0>,
        &'source mailbox::Domain<'d, Tcp, (), (), KeyTag<0>>,
    > for Empty
{
    fn register(
        &self,
        _: &conn::Activation<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>>,
    ) -> app::Admission {
        self.trace.admitted.set(self.trace.admitted.get() + 1);
        app::Admission::Attached
    }

    fn connect(
        &mut self,
        activation: conn::Activation<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), (), KeyTag<0>>,
        >,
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
        self.trace.connected.set(self.trace.connected.get() + 1);
    }
}

impl<'source, 'w, 'd: 'w>
    app::Exhausted<
        'w,
        'd,
        wire::Identity,
        KeyTag<0>,
        &'source mailbox::Domain<'d, Tcp, (), (), KeyTag<0>>,
    > for Empty
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), (), KeyTag<0>>,
        >,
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

impl<'source, 'w, 'd: 'w>
    app::Failed<
        'w,
        'd,
        wire::Identity,
        KeyTag<0>,
        &'source mailbox::Domain<'d, Tcp, (), (), KeyTag<0>>,
    > for Empty
{
    fn failed(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), (), KeyTag<0>>,
        >,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
        self.trace.failed.record(cause);
    }
}
