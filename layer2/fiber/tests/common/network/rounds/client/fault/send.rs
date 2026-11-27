use dope::manifold::network::wire;
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope::manifold::network::wire::receive::mode;
use dope::manifold::network::wire::send::reclaim;
use dope::manifold::network::wire::terminal::Terminal;
use dope_core::driver::route::Identity;

use crate::common::network::rounds::client::fault::{Context, Error};

pub struct Wire;

pub struct Conn<'d> {
    pub(crate) failed: bool,
    pub(crate) cause: &'d str,
}

pub struct Policy;

impl send::Policy<Wire> for Policy {
    type Reclaim = reclaim::OnComplete;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        plain: I,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Wire: 'w,
    {
        let (wire, _) = ready.parts();
        if plain.is_empty() || wire.failed {
            return ready.submit_input::<_, false>(plain);
        }
        wire.failed = true;
        let cause = terminal::Error::from_cause(Error::Protocol(wire.cause));
        end.terminal(Terminal::Failed(cause));
        ready.submit_input::<_, true>(plain)
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        (ready.idle::<false>(), send::Availability::Unchanged)
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> (send::Progress, send::Availability)
    where
        Wire: 'w,
    {
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.idle::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, Wire>,
        _: Option<terminal::Drain<'_, 'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, Wire>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> send::Progress
    where
        Wire: 'w,
    {
        ready.idle::<false>()
    }
}

impl failure::Errors<failure::Terminal> for Wire {
    type Error<'d>
        = Error<'d>
    where
        Self: 'd;
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd> = Conn<'d>;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = Context<'d>;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Context<'w>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = receive::Transparent<mode::Disabled>;
    type Send = Policy;
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Context<'w> {
    fn try_open(&mut self) -> Result<Option<(Conn<'w>, ())>, open::Error<'w, Wire>> {
        let conn = Conn {
            failed: false,
            cause: self.0,
        };
        Ok(Some((conn, ())))
    }
}
