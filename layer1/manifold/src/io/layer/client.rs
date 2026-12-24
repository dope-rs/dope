use crate::{
    desk,
    io::layer::{self, peer},
};
use std::convert;

/// who makes the TLS of a client; `()`: nobody, it speaks in the clear
#[diagnostic::on_unimplemented(
    message = "`{Self}` makes no TLS for a client",
    note = "who makes records alone stands behind a handshake, as in `dope_tls::Rustls<{Self}>`"
)]
pub trait Client: Sized + 'static {
    /// the settings of a connection
    type Side: Clone;
    /// `P` on a lane of the desk `U`, kept secret
    type Wire<'d, U, P>: desk::Carry<'d, U, Host = P::Host>
    where
        U: desk::Pool<Fault: From<layer::Fault>>,
        P: desk::Carry<'d, U> + layer::Secure<'d, Self::Side>;

    /// `None`: there is nobody to make it
    fn side(to: &peer::Peer<'_>) -> Result<Option<Self::Side>, layer::Refused>;
}

impl Client for () {
    type Side = convert::Infallible;
    type Wire<'d, U, P>
        = P
    where
        U: desk::Pool<Fault: From<layer::Fault>>,
        P: desk::Carry<'d, U> + layer::Secure<'d, convert::Infallible>;

    fn side(_: &peer::Peer<'_>) -> Result<Option<convert::Infallible>, layer::Refused> {
        Ok(None)
    }
}
