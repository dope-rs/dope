use crate::common::manifold::client::Case;
use dope_manifold::network::conn::egress::metadata::Queue;

use dope_core::driver::{self, route::KeyTag};
use dope_manifold::{
    client::{
        app::{self, request},
        close::{LocalOrigin, Reason},
        conn,
    },
    network::wire,
};
use dope_test::harness::signals::{Gate, Progress as _};
use o3::buffer::storage::Shared;

use crate::common::manifold::client::{
    self,
    Error::Finish,
    finish::{Error, shutdown::CONNECTIONS},
};

pub struct Epoch<const SHUTDOWN: bool = false> {
    pub(crate) conn: Gate,
    pub(crate) closed: Gate,
}

impl<'d, const SHUTDOWN: bool> app::Prepare<'d, (), Shared> for &Case<Epoch<SHUTDOWN>> {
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

impl<const SHUTDOWN: bool> client::Retire for Case<Epoch<SHUTDOWN>> {
    type Payload = Shared;
    type Mode = request::Disabled;
    const WATCH: bool = SHUTDOWN;

    fn retired(&self, _: &Reason) {
        self.audit.closed(&self.state.conn, &self.state.closed);
    }

    fn shutdown(&self) -> Option<client::Error> {
        let conn = self.state.conn.hits();
        let closed = self.state.closed.hits();
        (conn != CONNECTIONS as u32 || closed != 0).then_some(Finish(Error::Shutdown {
            connected: conn,
            closed,
        }))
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
