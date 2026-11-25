use dope::manifold::network::wire;
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope::manifold::network::wire::receive::mode;
use dope::manifold::network::wire::send::{Prepared, Storage, reclaim};
use dope::manifold::network::wire::send::raw::Payload;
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

    fn prepare<'a, 'd, ID: Identity + 'd, I: send::Source<'a>>(
        context: send::Context<'a, 'd, ID, Wire, Storage<'a, ()>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, Wire>>,
    ) -> terminal::Processed<Prepared<'a, Self::Reclaim, impl Payload<'a>>>
    where
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        let fail = !plain.is_empty() && !wire.failed;
        let output = send.input(plain);
        if !fail {
            return end.output(output);
        }
        wire.failed = true;
        let cause = terminal::Error::from_cause(Error::Protocol(wire.cause));
        end.terminal(output, Terminal::Failed(cause))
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
