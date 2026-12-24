use crate::wire::ask;
use dope::timer;
use rustls::{client, kernel, server, unbuffered};
use std::ops;

/// default time limit for a handshake
pub(crate) const LIMIT: timer::Span = timer::Span::ms(10_000);

pub(crate) fn offers(names: &[&[u8]]) -> Vec<Vec<u8>> {
    names.iter().map(|name| name.to_vec()).collect()
}

type Split<D> = (rustls::ExtractedSecrets, kernel::KernelConnection<D>);

pub trait Side<'d>: Clone {
    type Data;
    type Conn: ops::Deref<Target = unbuffered::UnbufferedConnectionCommon<Self::Data>>;
    /// the part of a failure that travels in the error
    type Cause;
    const SERVER: bool;

    fn limit(&self) -> timer::Span;
    fn ask(&self) -> Option<ask::Ask> {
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
    fn step<'c, 'i>(
        conn: &'c mut Self::Conn,
        bytes: &'i mut [u8],
    ) -> unbuffered::UnbufferedStatus<'c, 'i, Self::Data>;
    fn split(conn: Self::Conn) -> Result<Split<Self::Data>, rustls::Error>;
    fn ticket(
        more: &mut kernel::KernelConnection<Self::Data>,
        bytes: &[u8],
    ) -> Result<(), rustls::Error>;
    /// what the error carries, and what the connection keeps
    fn part(cause: rustls::Error) -> (Self::Cause, Option<rustls::Error>);
    fn told(cause: &Self::Cause) -> Option<&rustls::Error>;
}

impl<'d> Side<'d> for crate::Server<'d> {
    type Data = server::ServerConnectionData;
    type Conn = server::UnbufferedServerConnection;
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

    fn step<'c, 'i>(
        conn: &'c mut Self::Conn,
        bytes: &'i mut [u8],
    ) -> unbuffered::UnbufferedStatus<'c, 'i, Self::Data> {
        conn.process_tls_records(bytes)
    }

    fn split(conn: Self::Conn) -> Result<Split<Self::Data>, rustls::Error> {
        conn.dangerous_into_kernel_connection()
    }

    fn ticket(_: &mut kernel::KernelConnection<Self::Data>, _: &[u8]) -> Result<(), rustls::Error> {
        use rustls::InvalidMessage;
        Err(InvalidMessage::UnexpectedMessage("NewSessionTicket").into())
    }

    fn part(cause: rustls::Error) -> ((), Option<rustls::Error>) {
        ((), Some(cause))
    }

    fn told((): &()) -> Option<&rustls::Error> {
        None
    }
}

impl<'d> Side<'d> for crate::Client {
    type Data = client::ClientConnectionData;
    type Conn = client::UnbufferedClientConnection;
    type Cause = Box<rustls::Error>;
    const SERVER: bool = false;

    fn limit(&self) -> timer::Span {
        self.limit
    }

    fn ask(&self) -> Option<ask::Ask> {
        self.ask
    }

    fn start(&self) -> Result<Self::Conn, rustls::Error> {
        Self::Conn::new(self.config.clone(), self.name.clone())
    }

    fn step<'c, 'i>(
        conn: &'c mut Self::Conn,
        bytes: &'i mut [u8],
    ) -> unbuffered::UnbufferedStatus<'c, 'i, Self::Data> {
        conn.process_tls_records(bytes)
    }

    fn split(conn: Self::Conn) -> Result<Split<Self::Data>, rustls::Error> {
        conn.dangerous_into_kernel_connection()
    }

    fn ticket(
        more: &mut kernel::KernelConnection<Self::Data>,
        bytes: &[u8],
    ) -> Result<(), rustls::Error> {
        more.handle_new_session_ticket(bytes)
    }

    fn part(cause: rustls::Error) -> (Self::Cause, Option<rustls::Error>) {
        (cause.into(), None)
    }

    fn told(cause: &Self::Cause) -> Option<&rustls::Error> {
        Some(cause)
    }
}
