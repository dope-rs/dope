use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt::{self, queue::mailbox},
        close, conn, deadline, open as opening, session,
    },
    network::{
        connection::egress,
        wire::{self, Identity},
    },
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::Gate;
use o3::{
    base::cell::region,
    buffer::{pool, storage},
    mem::slot,
};

use crate::common::{
    contract::Report,
    manifold::client::{connect::Error, error},
};

pub struct App {
    pub(crate) pending: Cell<Option<egress::NonEmpty<Payload>>>,
    pub(crate) audit: Rc<Report<error::Error, 16>>,
    pub(crate) closed: Gate,
    pub(crate) reason: Rc<Cell<Option<close::Reason>>>,
}

pub const PAYLOAD: &[u8] = b"payload";

pub type Payload = egress::pair::Source<storage::Shared>;

pub fn pair(buffers: &pool::Pool, body: storage::Shared) -> Payload {
    let mut prefix = buffers.cursor().expect("header slot");
    prefix.try_append(b"h").expect("header bytes").commit();
    egress::pair::Source::try_new(prefix, body)
        .map_err(|rejected| rejected.into_parts().2)
        .expect("header and body")
        .into_inner()
}

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for App {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Payload;
    type Requests = request::Enabled;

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
        _: slot::Occupied<'_, Payload>,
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
        _: egress::Queue<'_, 'd, Payload>,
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

    fn policy(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::Permanent
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        if self.pending.get_mut().is_some() {
            self.audit.faults.record(Error::PendingCall.into());
        }
        self.reason.set(Some(*reason));
        self.closed.hit();
    }
}

impl<'w, 'd: 'w> app::Owned<'w, 'd, Identity> for App {
    const RETENTION: receive::limits::Retention = receive::limits::Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: wire::receive::Chunk<'w, 'd, Identity>,
        _: (),
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'w, 'd: 'w> app::Requests<'w, 'd, Identity> for App {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Payload>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let Some(payload) = self.pending.take() else {
            return;
        };
        match requests.admit(payload) {
            Ok(request::Admission::Ready(ready)) => ready.push(),
            Err(payload) | Ok(request::Admission::Saturated(payload)) => {
                self.pending.set(Some(payload));
                return;
            }
            Ok(request::Admission::Rejected(rejected)) => {
                Err::<(), _>(rejected.into_parts().1).expect("request admission");
                return;
            }
        }
        requests.close(close::Directive::reconnect(close::Reason::EndpointRetired));
        requests.close(close::Directive::cut_retry(close::Reason::Timeout(
            deadline::Kind::Inbound,
        )));
    }
}

impl<'source, 'w, 'd: 'w>
    app::Connected<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>> for App
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Payload>,
        _: &mut driver::Local<'d>,
    ) {
        let (completion, _, _, _) = activation.into_parts();
        match completion.try_settle(()) {
            Ok(((), Some(waiter))) => waiter.wake(),
            Ok(((), None)) | Err((_, ())) => {}
        }
    }
}

impl<'source, 'w, 'd: 'w>
    app::Exhausted<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>> for App
{
    fn exhaust(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), ()>,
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
    app::Failed<'w, 'd, Identity, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, (), ()>> for App
{
    fn failed(
        &mut self,
        completion: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, (), ()>,
        >,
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
