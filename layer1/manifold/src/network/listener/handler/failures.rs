use std::pin;

use dope_core::{driver::route::Identity, io::socket};
use crate::network::wire::{self, failure, open, terminal};

use crate::network::listener::{conn, handler};

/// Consumes exact failures for the original wire owner.
pub trait Policy<'w, 'd: 'w, A: handler::Application<'w, 'd, ID>, ID: Identity> {
    fn open_failed(app: pin::Pin<&mut A>, cause: open::Error<'w, A::Wire>);

    /// Optionally observes an accepted socket whose peer address is invalid.
    fn peer(_: pin::Pin<&mut A>, _: socket::Error) {}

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
    fn open_failed(_: pin::Pin<&mut A>, cause: open::Error<'w, A::Wire>) {
        cause.eliminate()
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
