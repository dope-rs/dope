use crate::{conn, errors, stream};
use conn::life::status::phase::Close;
use std::time;

/// Connection lifetime commands.
#[repr(transparent)]
pub struct Life<'access, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool> {
    machine: &'access mut conn::Machine<'d, DOMAIN, B>,
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    Life<'_, 'd, DOMAIN, B, RECONCILE>
{
    pub(super) fn new<'access>(
        machine: &'access mut conn::Machine<'d, DOMAIN, B>,
    ) -> Life<'access, 'd, DOMAIN, B, RECONCILE> {
        Life { machine }
    }

    pub(crate) fn expire(&mut self, now: time::Instant) {
        if self
            .machine
            .deadline()
            .is_none_or(|deadline| deadline > now)
        {
            return;
        }
        self.machine.peer.application_deadline = None;
        self.machine.peer.application_timeout = true;
        self.machine.peer.reconcile.set_ready(true);
    }

    pub fn close(&mut self, code: errors::Code, reason: Vec<u8>) {
        if let Some(change) = self.machine.queue_close(Close::LocalApplication {
            error_code: code,
            reason,
        }) {
            self.machine.record::<RECONCILE>(change.effects().bits());
        }
    }
}
