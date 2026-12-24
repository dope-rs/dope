use crate::{
    io::{self, layer},
    log,
};
use std::{convert, path};

/// who makes the TLS of a server; `()`: nobody, it speaks in the clear
///
/// ```
/// use dope_manifold::io::layer::{Secure, Server};
/// use std::convert::Infallible;
///
/// // in the clear the protocol of a connection is `P` itself
/// fn clear<'d, P: Secure<'d, Infallible>>(inner: P) -> <() as Server>::Wire<'d, P> {
///     inner
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` makes no TLS for a server",
    note = "who makes records alone stands behind a handshake, as in `dope_tls::Rustls<{Self}>`"
)]
pub trait Server: Sized + 'static {
    /// read at the start and sent to a worker; what changes later is told to `L`
    type Keys<L: log::Log>: Send;
    /// the settings of a worker
    type Door;
    /// what the handshakes of a worker share
    type Line<'d>: Default;
    /// the settings of a connection
    type Side<'d>: Clone;
    /// `P`, kept secret
    type Wire<'d, P: layer::Secure<'d, Self::Side<'d>>>: io::Protocol<'d, Host = P::Host, Hold = P::Hold, Load = P::Load>;

    /// bytes of a handshake whose peer says nothing more
    const HELLO: u32;
    /// so many of them stay until the connection ends
    const REST: u32;

    fn read<L: log::Log>(
        cert: &path::Path,
        key: &path::Path,
    ) -> Result<Self::Keys<L>, layer::Refused>;
    fn door<L: log::Log>(keys: Self::Keys<L>) -> Result<Self::Door, layer::Refused>;
    fn side<'d>(door: &Self::Door, alpn: &[&[u8]], line: &'d Self::Line<'d>) -> Self::Side<'d>;
}

impl Server for () {
    type Keys<L: log::Log> = convert::Infallible;
    type Door = convert::Infallible;
    type Line<'d> = ();
    type Side<'d> = convert::Infallible;
    type Wire<'d, P: layer::Secure<'d, convert::Infallible>> = P;

    const HELLO: u32 = 0;
    const REST: u32 = 0;

    fn read<L: log::Log>(
        _: &path::Path,
        _: &path::Path,
    ) -> Result<convert::Infallible, layer::Refused> {
        Err(layer::Refused::new("this server speaks no TLS"))
    }

    fn door<L: log::Log>(keys: convert::Infallible) -> Result<convert::Infallible, layer::Refused> {
        match keys {}
    }

    fn side(door: &convert::Infallible, _: &[&[u8]], (): &()) -> convert::Infallible {
        match *door {}
    }
}
