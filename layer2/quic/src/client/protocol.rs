use crate::runtime::mux::handler::{Delivery, writable};
use dope::core::{Errno, io::datagram::ReceiveError};
use std::net;
use std::pin;

use dope::{core::driver::result::SubmitError, manifold::network::datagram::RejectCause};

use crate::conn::{id, life::status::View, stream::Event};
use crate::errors::detail::Diagnostic;
use crate::runtime::receive::Storage;
use crate::wire::stream::Id;
use crate::{client, conn, errors};

pub(crate) type Pulled<T> = Result<Option<(client::AttemptId, T)>, errors::Access>;

/// Permanent failure retained by the exact client endpoint.
/// Further attempts are disabled; existing connections retain their close obligations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Access(errors::Access),
    Submit(SubmitError),
    Rejected(RejectCause),
    Exhausted {
        attempt: client::AttemptId,
        cause: client::Exhausted,
    },
    Timing {
        attempt: client::AttemptId,
        cause: conn::Timing,
    },
}

/// One native stream event, with at most one original receive fragment.
pub enum Stream<B> {
    Readable { id: Id, data: Option<B>, end: bool },
    Reset { id: Id, error_code: errors::Code },
    Stopped { id: Id, error_code: errors::Code },
    Writable,
}

pub enum Notice<'scope, 'd, const DOMAIN: u8, R: Storage<'d>> {
    Diagnostic {
        peer: net::SocketAddr,
        detail: &'scope Diagnostic,
        bytes: usize,
    },
    Closing(client::SlotScope<'scope>, View<'scope, 'd, DOMAIN, R>),
    Receive(ReceiveError),
    Send {
        endpoint: id::Domain<id::Driver<'d>, DOMAIN>,
        peer: net::SocketAddr,
        error: Errno,
        bytes: usize,
    },
}

pub trait Protocol<'d> {
    type Receive: Storage<'d>;
    type Writable: writable::Interest;

    const CLOSING: bool = false;
    const SEND_ERRORS: bool = false;
    const DATAGRAMS: Delivery = Delivery::Push;
    const STREAMS: Delivery = Delivery::Push;

    fn connect<'scope>(self: pin::Pin<&'scope mut Self>, slot: client::SlotScope<'scope>);

    fn failed(
        self: pin::Pin<&mut Self>,
        attempt: client::AttemptScope<'_, 'd>,
        error: errors::Connect,
    );

    fn datagram<'scope>(
        self: pin::Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        data: Self::Receive,
    );

    /// Delivers bytes and clean receive EOF status for the currently bound attempt.
    /// Process present bytes before `end`; absent data is delivered only at EOF.
    /// Retained receive credit can allow a duplicate FIN to repeat the end status.
    fn stream<'scope>(
        self: pin::Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        id: Id,
        data: Option<Self::Receive>,
        end: bool,
    );

    /// Delivers peer Reset and Stopped events for the currently bound attempt.
    fn stream_event<'scope>(
        self: pin::Pin<&'scope mut Self>,
        slot: client::SlotScope<'scope>,
        event: Event,
    );

    fn close<'scope>(self: pin::Pin<&'scope mut Self>, slot: client::SlotScope<'scope>);

    fn packet_error(
        self: pin::Pin<&mut Self>,
        from: net::SocketAddr,
        error: errors::Receive,
        len: usize,
    );

    fn notice<const DOMAIN: u8>(
        self: pin::Pin<&mut Self>,
        notice: Notice<'_, 'd, DOMAIN, Self::Receive>,
    );

    fn certificate<const DOMAIN: u8>(
        self: pin::Pin<&mut Self>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        from: net::SocketAddr,
        failure: &rustls::Error,
    );
}
