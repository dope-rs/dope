use crate::common::{Source, scenario::case::attempt::settle};
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::cell::Cell;

use dope_core::driver::{self, route::KeyTag, schedule::app::Work};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, Application, connect, failure::Observed, request, resume},
        attempt, close,
        conn::{self, open},
    },
    network::{
        conn::egress,
        wire::{self, receive::Chunk},
    },
};
use dope_test::harness::observe;
use o3::{base::cell::region, buffer::storage::Shared, mem::slot};

use crate::common::manifold::client::{self, Report};

#[derive(Default)]
pub struct Trace {
    pub(crate) audit: Report,
    pub(crate) admitted: Cell<usize>,
    pub(crate) connected: Cell<usize>,
    pub(crate) failed: observe::Trace<attempt::ConnectFault, 16>,
    pub(crate) prepared: Cell<usize>,
    pub(crate) closed: Cell<usize>,
    pub(crate) drained: Cell<usize>,
    pub(crate) reason: Cell<Option<close::Reason>>,
}

impl<'d> app::Prepare<'d, (), Shared> for &Trace {
    fn prepare(self, _: app::Output<'_, 'd, (), Shared>) {
        self.prepared.set(self.prepared.get() + 1);
    }
}

impl<'w, 'd: 'w> Application<'w, 'd, wire::Identity, KeyTag<0>> for &Trace {
    type ConnState = ();
    type Continuation = resume::Complete;
    type Connect = connect::Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(*self)
    }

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

    fn clear_recv(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        reason: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        self.closed.set(self.closed.get() + 1);
        if self.reason.get().is_none() {
            self.reason.set(Some(reason));
        }
        egress::Cleared::Done
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.drained.set(self.drained.get() + 1);
    }
}

impl<'w, 'd: 'w> app::Owned<'w, 'd, wire::Identity, KeyTag<0>> for &Trace {
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: Chunk<'w, 'd, wire::Identity, crate::common::Open>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

impl<'source, 'w, 'd: 'w> app::Connected<'w, 'd, wire::Identity, KeyTag<0>, Source<'source, 'd, ()>>
    for &Trace
{
    fn register(
        &self,
        _: &conn::Activation<'_, 'd, KeyTag<0>, Source<'source, 'd, ()>>,
    ) -> app::Admission {
        self.admitted.set(self.admitted.get() + 1);
        app::Admission::Attached
    }

    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>, Source<'source, 'd, ()>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (key, _, _, _) = opened.into_parts();
        settle(key, &self.audit.faults);
        self.connected.set(self.connected.get() + 1);
    }
}

impl<'source, 'w, 'd: 'w> app::Exhausted<'w, 'd, wire::Identity, KeyTag<0>, Source<'source, 'd, ()>>
    for &Trace
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, Source<'source, 'd, ()>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        settle(key, &self.audit.faults);
        self.audit.faults.record(client::Error::Open(cause));
    }
}

impl<'source, 'w, 'd: 'w> app::Failed<'w, 'd, wire::Identity, KeyTag<0>, Source<'source, 'd, ()>>
    for &Trace
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<0>, Source<'source, 'd, ()>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        settle(key, &self.audit.faults);
        self.failed.record(cause);
    }
}
