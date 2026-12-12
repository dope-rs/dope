use crate::common::{Source, scenario::case::attempt::settle};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, rc::Rc};

use dope_core::driver::{self, route::KeyTag};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        close, conn, deadline, session,
    },
    network::{
        conn::egress::{self, pair},
        wire::{Identity, receive::Chunk},
    },
};
use dope_test::harness::signals::Gate;
use o3::{base::cell::region, buffer::storage, mem::slot};

use crate::common::manifold::client::{self, Case, connect::Error};

pub struct App {
    pub(crate) pending: Cell<Option<egress::NonEmpty<Payload>>>,
    pub(crate) closed: Gate,
    pub(crate) reason: Rc<Cell<Option<close::Reason>>>,
}

type Payload = pair::Source<storage::Shared>;

impl<'w, 'd: 'w> app::Application<'w, 'd, Identity> for Case<App> {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = Full;
    type Failure = Observed;
    type Send = Payload;
    type Requests = request::Enabled;

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<false>())
    }

    fn io_fail(
        &mut self,
        cause: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(cause));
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
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        if self.state.pending.get_mut().is_some() {
            self.audit.faults.record(Error::PendingCall.into());
        }
        self.state.reason.set(Some(*reason));
        self.state.closed.hit();
    }
}

impl<'w, 'd: 'w> app::Owned<'w, 'd, Identity> for Case<App> {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: Chunk<'w, 'd, Identity, crate::common::Open>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'w, 'd: 'w> app::Requests<'w, 'd, Identity> for Case<App> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, KeyTag<0>, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Payload>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        let Some(payload) = self.state.pending.take() else {
            return;
        };
        match requests.admit(payload) {
            Ok(request::Admission::Ready(ready)) => ready.push(),
            Err(payload) | Ok(request::Admission::Saturated(payload)) => {
                self.state.pending.set(Some(payload));
                return;
            }
            Ok(request::Admission::Rejected(rejected)) => {
                self.audit
                    .faults
                    .record(client::Error::Admit(rejected.into_parts().1));
                return;
            }
        }
        requests.close(close::Directive::reconnect(close::Reason::EndpointRetired));
        requests.close(close::Directive::cut_retry(close::Reason::Timeout(
            deadline::Kind::Inbound,
        )));
    }
}

impl<'source, 'w, 'd: 'w> app::Connected<'w, 'd, Identity, KeyTag<0>, Source<'source, 'd, ()>>
    for Case<App>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>, Source<'source, 'd, ()>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Payload>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, _, _) = opened.into_parts();
        settle(key, &self.audit.faults);
    }
}
