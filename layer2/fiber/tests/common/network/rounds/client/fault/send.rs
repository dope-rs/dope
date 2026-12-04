use std::task::Poll;

use dope::manifold::network::wire;
use dope::manifold::network::wire::receive::mode;
use dope::manifold::network::wire::send::{progress, reclaim};
use dope::manifold::network::wire::{failure, open, receive, send, terminal};
use dope_core::driver::route::Identity;

use crate::common::network::rounds::client::fault::{Context, Error};

pub struct Wire;

pub struct Conn<'d> {
    pub(crate) failed: bool,
    pub(crate) cause: &'d str,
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
    type Reclaim = reclaim::OnComplete;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        wire: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        plain: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if plain.is_empty() || wire.failed {
            return Poll::Ready(Ok(()));
        }
        wire.failed = true;
        Poll::Ready(Err(terminal::Error::from_cause(Error::Protocol(
            wire.cause,
        ))))
    }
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
