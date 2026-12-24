use dope::timer;
use dope_manifold::io::layer::{self, peer};
use rustls::{client, server};

/// default time limit for a handshake
pub(crate) const LIMIT: timer::Span = timer::Span::ms(10_000);

pub(crate) fn offers(names: &[&[u8]]) -> Vec<Vec<u8>> {
    names.iter().map(|name| name.to_vec()).collect()
}

/// who makes the records of a connection after its handshake
pub(crate) type Records<'d, S> =
    <<S as Side<'d>>::Maker as layer::Maker<<S as Side<'d>>::Conn>>::Records;

pub trait Side<'d>: Clone {
    type Conn: crate::Conn;
    type Maker: layer::Maker<Self::Conn, Records: layer::Records<Error = rustls::Error>>;
    /// the part of a failure that travels in the error
    type Cause;
    const SERVER: bool;

    fn limit(&self) -> timer::Span;
    fn ask(&self) -> Option<peer::Ask> {
        None
    }
    fn line(&self) -> Option<&'d crate::Line<'d>> {
        None
    }
    fn start(&self) -> Result<Self::Conn, rustls::Error>;
    /// a second connection to replay the same input on, if this error allows one
    fn again(&self, _: &rustls::Error) -> Option<Self::Conn> {
        None
    }
    /// what the error carries, and what the connection keeps
    fn part(cause: rustls::Error) -> (Self::Cause, Option<rustls::Error>);
    fn told(cause: &Self::Cause) -> Option<&rustls::Error>;
}

impl<'d, R> Side<'d> for crate::Server<'d, R>
where
    R: layer::Maker<
            server::UnbufferedServerConnection,
            Records: layer::Records<Error = rustls::Error>,
        >,
{
    type Conn = server::UnbufferedServerConnection;
    type Maker = R;
    type Cause = ();
    const SERVER: bool = true;

    fn limit(&self) -> timer::Span {
        self.line.limit
    }

    fn line(&self) -> Option<&'d crate::Line<'d>> {
        Some(self.line)
    }

    fn start(&self) -> Result<Self::Conn, rustls::Error> {
        Self::Conn::new(self.door.first.clone())
    }

    fn again(&self, cause: &rustls::Error) -> Option<Self::Conn> {
        Self::Conn::new(self.door.again(cause)?.clone()).ok()
    }

    fn part(cause: rustls::Error) -> ((), Option<rustls::Error>) {
        ((), Some(cause))
    }

    fn told((): &()) -> Option<&rustls::Error> {
        None
    }
}

impl<'d, R> Side<'d> for crate::Client<R>
where
    R: layer::Maker<
            client::UnbufferedClientConnection,
            Records: layer::Records<Error = rustls::Error>,
        >,
{
    type Conn = client::UnbufferedClientConnection;
    type Maker = R;
    type Cause = Box<rustls::Error>;
    const SERVER: bool = false;

    fn limit(&self) -> timer::Span {
        self.limit
    }

    fn ask(&self) -> Option<peer::Ask> {
        self.ask
    }

    fn start(&self) -> Result<Self::Conn, rustls::Error> {
        Self::Conn::new(self.config.clone(), self.name.clone())
    }

    fn part(cause: rustls::Error) -> (Self::Cause, Option<rustls::Error>) {
        (cause.into(), None)
    }

    fn told(cause: &Self::Cause) -> Option<&rustls::Error> {
        Some(cause)
    }
}
