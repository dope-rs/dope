use crate::common::manifold::client::Case;
use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;

use dope_core::driver::{self, route::KeyTag, schedule::ready};
use dope_manifold::{
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        close::{self, LocalOrigin, Reason},
        conn::{self},
    },
    network::wire,
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::{buffer::storage::Shared, mem::slot};

use crate::common::manifold::client::{
    self,
    Error::Finish,
    finish::{Error, shutdown::CONNECTIONS},
};

pub struct Epoch<const SHUTDOWN: bool = false> {
    pub(crate) conn: Gate,
    pub(crate) closed: Gate,
}

impl<'d, const SHUTDOWN: bool> app::Prepare<'d, (), Shared> for &mut Case<Epoch<SHUTDOWN>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        if !out.queue.is_empty() {
            self.audit.faults.record(Finish(Error::Flush {
                connected: self.state.conn.hits(),
                closed: self.state.closed.hits(),
                empty: false,
            }));
        }
    }
}

impl<const SHUTDOWN: bool> app::Stop for &mut Case<Epoch<SHUTDOWN>> {
    fn stop(self) {
        let conn = self.state.conn.hits();
        let closed = self.state.closed.hits();
        if conn != CONNECTIONS as u32 || closed != 0 {
            self.audit.faults.record(Finish(Error::Shutdown {
                connected: conn,
                closed,
            }));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> app::Application<'w, 'd, W>
    for Case<Epoch<SHUTDOWN>>
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<true>())
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.closed.hit();
        let conn = self.state.conn.hits();
        let closed = self.state.closed.hits();
        if closed > conn {
            self.audit.faults.record(Finish(Error::Epoch {
                connected: conn,
                closed,
            }));
        }
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        SHUTDOWN.then_some(self)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const SHUTDOWN: bool> app::Connected<'w, 'd, W>
    for Case<Epoch<SHUTDOWN>>
{
    fn connect(
        &mut self,
        _: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.state.conn.hit();
    }
}

impl<const SHUTDOWN: bool> client::Input for Epoch<SHUTDOWN> {
    type Observation = ();

    fn quarantine(&self, reason: Reason, audit: &client::Report) {
        let conn = self.conn.hits();
        if SHUTDOWN {
            if reason != Reason::Local(LocalOrigin::RuntimeShutdown) || conn != CONNECTIONS as u32 {
                audit.faults.record(Finish(Error::ShutdownRetired {
                    reason,
                    connected: conn,
                }));
            }
            return;
        }
        let closed = self.closed.hits();
        if conn <= closed {
            audit.faults.record(Finish(Error::Epoch {
                connected: conn,
                closed,
            }));
        }
    }
}
