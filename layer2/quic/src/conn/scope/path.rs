use crate::{conn, stream};
use conn::wire::path::probe;

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Rotation {
    Queued,
    Unavailable,
}

/// Path validation and connection-ID commands.
#[repr(transparent)]
pub struct Path<'access, 'd, const DOMAIN: u8, B: stream::Recv = Vec<u8>, const RECONCILE: bool = false> {
    machine: &'access mut conn::Machine<'d, DOMAIN, B>,
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    Path<'_, 'd, DOMAIN, B, RECONCILE>
{
    pub(super) fn new<'access>(
        machine: &'access mut conn::Machine<'d, DOMAIN, B>,
    ) -> Path<'access, 'd, DOMAIN, B, RECONCILE> {
        Path { machine }
    }

    pub(crate) fn reject_gso(&mut self, key: std::num::NonZero<u64>) {
        if self.machine.path.gso == Some(key) {
            self.machine.path.gso = None;
        }
    }

    /// Queues an application probe with a distinct token for each request.
    /// Cancel it when the application stops waiting for its response.
    pub fn try_probe(&mut self, data: [u8; 8]) -> Result<(), probe::Error> {
        let state = self.machine.egress.lifecycle.state;
        if state != conn::State::Established {
            return Err(probe::Error::State { state, data });
        }
        self.machine.control.try_probe(data, None)?;
        self.machine.record::<RECONCILE>(conn::Effects::TRANSMIT);
        Ok(())
    }

    /// Releases an outstanding application probe, returning whether it existed.
    /// Later responses to its token are ignored. Migration probes stay owned
    /// by the connection and cannot be canceled here.
    pub fn cancel_probe(&mut self, data: [u8; 8]) -> bool {
        if !self.machine.control.cancel_probe(data) {
            return false;
        }
        self.machine.record::<RECONCILE>(conn::Effects::SCHEDULER);
        true
    }

    pub(crate) fn rotate(&mut self) -> Rotation {
        use conn::wire::path::local;

        if self.machine.egress.lifecycle.state != conn::State::Established {
            return Rotation::Unavailable;
        }
        match self.machine.path.local.rotate() {
            local::Rotation::Queued => {}
            local::Rotation::Unavailable => return Rotation::Unavailable,
        }
        let pending = self
            .machine
            .control
            .cid_admission(&self.machine.path.local)
            .is_some();
        self.machine.egress.derived.advertise(pending);
        self.machine
            .record::<RECONCILE>(conn::Effects::TRANSMIT | conn::Effects::ROUTING);
        Rotation::Queued
    }
}
