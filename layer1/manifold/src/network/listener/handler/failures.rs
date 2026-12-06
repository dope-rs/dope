use std::{convert::Infallible, pin};

use crate::network::wire::{self, failure, open, terminal};
use dope_core::{dope_sys::io::socket::addr, driver::route::Identity};

use crate::network::listener::{conn, handler};

pub trait Build<A> {
    fn rejected(self, app: pin::Pin<&mut A>);
}

impl<A> Build<A> for Infallible {
    fn rejected(self, _: pin::Pin<&mut A>) {
        match self {}
    }
}

pub enum Open<'w, W: wire::Spec + 'w> {
    Peer(addr::Error),
    Wire(open::Error<'w, W>),
}

/// Consumes exact failures for the original wire owner.
pub trait Policy<'w, 'd: 'w, A: handler::Application<'w, 'd, ID>, ID: Identity> {
    fn open_failed(app: pin::Pin<&mut A>, cause: Open<'w, A::Wire>);

    fn wire_failed(
        app: pin::Pin<&mut A>,
        state: &mut A::Conn,
        conn: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        cause: terminal::Error<'w, A::Wire>,
    );
}

/// Eliminates failures excluded by the wire's type.
pub struct Close;

impl<'w, 'd: 'w, A, ID: Identity> Policy<'w, 'd, A, ID> for Close
where
    A: handler::Application<'w, 'd, ID>,
    A::Wire: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never>,
{
    fn open_failed(_: pin::Pin<&mut A>, cause: Open<'w, A::Wire>) {
        if let Open::Wire(cause) = cause {
            cause.eliminate()
        }
    }

    fn wire_failed(
        _: pin::Pin<&mut A>,
        _: &mut A::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        cause: terminal::Error<'w, A::Wire>,
    ) {
        cause.eliminate()
    }
}
