use std::{cell::Cell, time};

use dope_quic::{
    client::{self, protocol},
    conn::life::options::Options,
    errors,
};

use dope_quic::{
    conn::{id, stream::Event},
    runtime::mux::handler::writable,
    wire::stream::Id,
};
use std::{net::SocketAddr, pin::Pin};

pub struct Config<'a> {
    pub defer: bool,
    pub started: &'a Cell<Option<(client::AttemptId, time::Instant)>>,
}

impl client::ConfigSource for Config<'_> {
    fn config<'scope, 'd>(
        &'scope mut self,
        attempt: client::AttemptScope<'scope, 'd>,
    ) -> Option<Options> {
        assert!(
            self.started
                .replace(Some((attempt.id(), attempt.started_at().into())))
                .is_none(),
            "a failed retry deadline seals further attempts"
        );
        (!self.defer).then(Options::default)
    }
}

pub struct Backoff<'a>(pub &'a Cell<usize>);

impl client::Backoff for Backoff<'_> {
    fn retry_after<'scope>(&'scope self, retry: client::RetryScope<'scope>) -> time::Duration {
        assert_eq!(retry.previous_id().generation(), 1);
        assert_eq!(retry.next_id().generation(), 2);
        self.0.set(self.0.get() + 1);
        time::Duration::MAX
    }
}

#[derive(Default)]
pub struct Events {
    pub closes: usize,
    pub error: Option<crate::common::runtime::Error>,
    pub terminal: Option<Event>,
}

impl<'d> protocol::Protocol<'d> for &mut Events {
    type Receive = Vec<u8>;
    type Writable = writable::Off;

    fn connect<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Connected(slot.id()));
    }

    fn failed(self: Pin<&mut Self>, _: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Connect(error));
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

    fn close<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {
        self.get_mut().closes += 1;
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Receive(error));
    }

    fn diagnostic(
        self: Pin<&mut Self>,
        _: SocketAddr,
        detail: &errors::detail::Diagnostic,
        _: usize,
    ) {
        self.get_mut()
            .error
            .get_or_insert(crate::common::runtime::Error::Diagnostic(detail.clone()));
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
}
