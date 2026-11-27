use std::time;

use dope::core::driver::schedule::clock;

use crate::{conn, stream};

/// Application scheduling auth for one connection turn.
#[repr(transparent)]
pub struct App<'access, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool> {
    machine: &'access mut conn::Machine<'d, DOMAIN, B>,
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    App<'_, 'd, DOMAIN, B, RECONCILE>
{
    pub(super) fn new<'access>(
        machine: &'access mut conn::Machine<'d, DOMAIN, B>,
    ) -> App<'access, 'd, DOMAIN, B, RECONCILE> {
        App { machine }
    }

    pub fn set_ready(&mut self, ready: bool) {
        let ready = ready && !self.machine.is_closing();
        self.machine.peer.reconcile.set_ready(ready);
    }

    pub fn ready(&mut self) {
        self.set_ready(true);
    }

    pub fn idle(&mut self) {
        self.set_ready(false);
    }

    fn sync_at(&mut self, deadline: Option<time::Instant>) -> conn::Mutation {
        let mutation = self.machine.set_deadline(deadline);
        if mutation != conn::Mutation::Unchanged {
            self.machine
                .record::<RECONCILE>(conn::Effects::DEADLINE_EXACT);
        }
        mutation
    }

    pub fn sync<'clock>(&mut self, deadline: Option<clock::Deadline<'clock>>) -> conn::Mutation {
        self.sync_at(deadline.map(clock::Deadline::into_raw))
    }
}
