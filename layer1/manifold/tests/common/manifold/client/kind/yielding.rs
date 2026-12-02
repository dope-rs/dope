use std::{cell::Cell, rc::Rc, task::Poll};

use dope_core::{
    driver::{self, route, schedule::ready},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, Application, connect::Full, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close::{self, Directive, LocalOrigin, Reason},
        conn, open as opening,
    },
    network::{
        connection::egress,
        wire::{self, Identity},
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::{
    contract::Report,
    manifold::client::{
        error::{self, Error::Kind},
        kind::Error,
    },
};

pub struct Yielding {
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) conn: Gate,
    pub(crate) quiesced: Gate,
    pub(crate) retired: Gate,
    pub(crate) pending: Cell<bool>,
    pub(crate) checks: Rc<Cell<usize>>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, Identity, ID> for Yielding {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Enabled;

    fn quiesce(&self, _: conn::Id<'d, ID>, _: &mut driver::Local<'d>) -> Poll<()> {
        let checks = self.checks.get() + 1;
        self.checks.set(checks);
        if checks > 1 {
            self.quiesced.hit();
            Poll::Ready(())
        } else {
            Poll::Pending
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
        error: dope_core::Errno,
        _: conn::Id<'d, ID>,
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
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: &mut (),
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.retired.hit();
    }

    fn shutdown(&mut self) {
        let quiesced = self.quiesced.hits();
        let retired = self.retired.hits();
        if (quiesced, retired) != (1, 1) {
            self.audit
                .faults
                .record(Kind(Error::QuiesceShutdown { quiesced, retired }));
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> app::Owned<'w, 'd, Identity, ID> for Yielding {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: wire::receive::Chunk<'w, 'd, Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.audit.faults.record(Kind(Error::Received));
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: route::Identity>
    app::Connected<'w, 'd, Identity, ID, &'source mailbox::Domain<'d, Tcp, u64, (), ID>>
    for Yielding
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, u64, (), ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, _, _, _) = activation.into_parts();
        let _ = completion.try_settle(());
        self.conn.hit();
        self.pending.set(true);
    }
}

impl<'source, 'w, 'd: 'w, ID: route::Identity>
    app::Exhausted<'w, 'd, Identity, ID, &'source mailbox::Domain<'d, Tcp, u64, (), ID>>
    for Yielding
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, u64, (), ID>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.audit.faults.record(error::Error::Open(cause));
    }
}

impl<'source, 'w, 'd: 'w, ID: route::Identity>
    app::Failed<'w, 'd, Identity, ID, &'source mailbox::Domain<'d, Tcp, u64, (), ID>> for Yielding
{
    fn failed(
        &mut self,
        completion: attempt::Completion<'_, 'd, ID, &'source mailbox::Domain<'d, Tcp, u64, (), ID>>,
        error: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        let _ = completion.try_settle(());
        self.audit.faults.record(error::Error::Connect(error));
    }
}

impl<'w, 'd: 'w, ID: route::Identity + 'd> app::Requests<'w, 'd, Identity, ID> for Yielding {
    fn drain(
        &self,
        _: &mut dope_manifold::client::session::Connection<'w, 'd, ID, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Shared, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if self.pending.replace(false) {
            requests.close(Directive::cut_final(Reason::Local(
                LocalOrigin::ResourceFailure,
            )));
        }
    }
}
