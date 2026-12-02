use std::{cell::Cell, time::Duration};

use dope_quic::{
    client::{self, auth, protocol},
    conn::life::options::Options,
    errors,
};

use super::traces::Immediate;
use dope_quic::{
    conn::{id, stream::Event},
    runtime::mux::handler::writable,
    wire::stream::Id,
};
use std::{net::SocketAddr, pin::Pin};

pub struct Config<'a>(pub &'a Cell<Option<client::AttemptId>>);

impl client::ConfigSource for Config<'_> {
    fn config<'scope, 'd>(
        &'scope mut self,
        attempt: client::AttemptScope<'scope, 'd>,
    ) -> Option<Options> {
        self.0.set(Some(attempt.id()));
        Some(Options::default())
    }
}

pub struct Protocol;

impl<'d> protocol::Protocol<'d> for Protocol {
    type Receive = Vec<u8>;
    type Writable = writable::Off;

    fn connect<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {}
    fn failed(self: Pin<&mut Self>, _: client::AttemptScope<'_, 'd>, _: errors::Connect) {}
    fn datagram<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: Vec<u8>) {}
    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Id,
        _: Option<Vec<u8>>,
        _: bool,
    ) {
    }
    fn stream_event<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: Event) {}
    fn close<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>) {}
    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, _: errors::Receive, _: usize) {}
    fn diagnostic(self: Pin<&mut Self>, _: SocketAddr, _: &errors::detail::Diagnostic, _: usize) {}
    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        _: &rustls::Error,
    ) {
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, 'a> {
    #[pin]
    #[app(control)]
    pub first: client::Dialer<'d, 'd, 1, Protocol, Immediate, auth::Owned, Config<'a>>,
    #[pin]
    #[app(control)]
    pub second: client::Dialer<'d, 'd, 2, Protocol, Immediate, auth::Owned, Config<'a>>,
}

pub const TIMEOUT: Duration = Duration::from_secs(2);
