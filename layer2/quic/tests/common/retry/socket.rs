use std::{net::SocketAddr, pin::Pin};

use dope::core::{Errno, driver::schedule::clock, io::datagram::ReceiveError};
use dope::manifold::network::datagram::send;
use dope_quic::{
    client::{self, protocol},
    conn::{id, stream::Event},
    errors,
    runtime::mux::handler::writable,
    wire::stream::Id,
};

pub struct Events {
    pub destination: SocketAddr,
    pub expected: Errno,
    pub settled: usize,
    pub error: Option<crate::common::runtime::Error>,
    pub terminal: Option<Event>,
}

impl Events {
    fn settled(&mut self, destination: SocketAddr, outcome: &send::Outcome, payload: &[u8]) {
        if let send::Outcome::Failed(error) | send::Outcome::GsoFailed(error) = outcome {
            assert_eq!(destination, self.destination);
            assert_eq!(*error, self.expected);
            assert!(!payload.is_empty());
            self.settled += 1;
        }
    }
}

impl<'d> protocol::Protocol<'d> for &mut Events {
    type Receive = Vec<u8>;
    type Writable = writable::On;

    fn connect<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Connected(slot.id()));
    }

    fn failed(self: Pin<&mut Self>, attempt: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Attempt {
                attempt: attempt.id(),
                error,
            });
    }

    fn datagram<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: Vec<u8>) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::PushDatagram);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Id,
        _: Option<Vec<u8>>,
        _: bool,
    ) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::PushStream);
    }

    fn stream_event<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        event: Event,
    ) {
        match event {
            Event::Reset { .. } | Event::Stopped { .. } => {
                self.get_mut().terminal.get_or_insert(event);
            }
            Event::Writable | Event::Readable { .. } => {}
        }
    }

    fn close<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {}

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Receive(error));
    }

    fn diagnostic(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: &errors::detail::Diagnostic,
        _: usize,
    ) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Diagnostic(error.clone()));
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Certificate(error.clone()));
    }

    fn receive_error<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, DOMAIN>,
        error: ReceiveError,
    ) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::NativeReceive(error));
    }

    fn settled_queued<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, DOMAIN>,
        _: <id::Driver<'d> as id::Temporal>::Queued<DOMAIN>,
        destination: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.get_mut().settled(destination, outcome, payload);
    }

    fn settled_flight<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, DOMAIN>,
        _: <id::Driver<'d> as id::Temporal>::Flight<DOMAIN>,
        destination: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.get_mut().settled(destination, outcome, payload);
    }
}
