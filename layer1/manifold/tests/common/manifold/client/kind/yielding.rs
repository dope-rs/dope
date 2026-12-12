use crate::common::{Source, scenario::case::attempt::settle};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, rc::Rc, task::Poll};

use dope_core::driver::{self, route};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, Application, connect::Full, failure::Observed, request, resume},
        close::{self, Directive, LocalOrigin, Reason},
        conn, session,
    },
    network::wire::{Identity, receive::Chunk},
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::manifold::client::{self, Case, Error::Kind, kind::Error};

pub struct Yielding {
    pub(crate) conn: Gate,
    pub(crate) quiesced: Gate,
    pub(crate) retired: Gate,
    pub(crate) pending: Cell<bool>,
    pub(crate) checks: Rc<Cell<usize>>,
}

impl app::Stop for &mut Case<Yielding> {
    fn stop(self) {
        let quiesced = self.state.quiesced.hits();
        let retired = self.state.retired.hits();
        if (quiesced, retired) != (1, 1) {
            self.audit
                .faults
                .record(Kind(Error::QuiesceShutdown { quiesced, retired }));
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity + 'd> Application<'w, 'd, Identity, ID> for Case<Yielding> {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Enabled;

    fn quiesce(&self, _: conn::Id<'d, ID>, _: &mut driver::Local<'d>) -> Poll<()> {
        let checks = self.state.checks.get() + 1;
        self.state.checks.set(checks);
        if checks > 1 {
            self.state.quiesced.hit();
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        Some(self.audit.send_counts::<false>())
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, ID>,
        _: &mut (),
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.retired.hit();
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Some(self)
    }
}

impl<'w, 'd: 'w, ID: route::Identity + 'd> app::Owned<'w, 'd, Identity, ID> for Case<Yielding> {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, Identity, crate::common::Open>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        self.audit.faults.record(Kind(Error::Received));
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w, ID: route::Identity + 'd>
    app::Connected<'w, 'd, Identity, ID, Source<'source, 'd, u64, ID>> for Case<Yielding>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, ID, Source<'source, 'd, u64, ID>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, _, _) = opened.into_parts();
        settle(key, &self.audit.faults);
        self.state.conn.hit();
        self.state.pending.set(true);
    }
}

impl<'w, 'd: 'w, ID: route::Identity + 'd> app::Requests<'w, 'd, Identity, ID> for Case<Yielding> {
    fn drain(
        &self,
        _: &mut session::Connection<'w, 'd, ID, Self, Identity>,
        requests: &mut request::Requests<'_, '_, 'd, Shared, ID>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if self.state.pending.replace(false) {
            requests.close(Directive::cut_final(Reason::Local(
                LocalOrigin::ResourceFailure,
            )));
        }
    }
}
