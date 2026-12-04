use std::{marker::PhantomData, net::SocketAddr, pin::Pin};

use crate::common::runtime::Error;
use dope::core::Errno;
use dope_quic::{
    client::{self, protocol},
    conn::{id, stream::Event},
    errors,
    runtime::mux::handler::writable,
    wire::stream::Id,
};

pub struct Send {
    pub destination: SocketAddr,
    pub expected: Errno,
    pub settled: usize,
}

pub struct Events<W = writable::Off, const N: usize = 0> {
    pub sends: [Send; N],
    pub closes: usize,
    pub error: Option<Error>,
    pub terminal: Option<Event>,
    interest: PhantomData<fn() -> W>,
}

impl<W, const N: usize> Events<W, N> {
    pub fn new(_: W, sends: [Send; N]) -> Self {
        Self {
            sends,
            closes: 0,
            error: None,
            terminal: None,
            interest: PhantomData,
        }
    }
}

impl<'d, W: writable::Interest, const N: usize> protocol::Protocol<'d> for &mut Events<W, N> {
    type Receive = Vec<u8>;
    type Writable = W;
    const SEND_ERRORS: bool = true;

    fn connect<'scope>(self: Pin<&'scope mut Self>, slot: client::SlotScope<'scope>) {
        self.get_mut()
            .error
            .get_or_insert(Error::Connected(slot.id()));
    }

    fn failed(self: Pin<&mut Self>, attempt: client::AttemptScope<'_, 'd>, error: errors::Connect) {
        self.get_mut().error.get_or_insert(Error::Attempt {
            attempt: attempt.id(),
            error,
        });
    }

    fn datagram<'scope>(self: Pin<&'scope mut Self>, _: client::SlotScope<'scope>, _: Vec<u8>) {
        self.get_mut().error.get_or_insert(Error::PushDatagram);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: client::SlotScope<'scope>,
        _: Id,
        _: Option<Vec<u8>>,
        _: bool,
    ) {
        self.get_mut().error.get_or_insert(Error::PushStream);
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
        self.get_mut().error.get_or_insert(Error::Receive(error));
    }

    fn notice<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        notice: protocol::Notice<'_, 'd, DOMAIN, Self::Receive>,
    ) {
        match notice {
            protocol::Notice::Receive(error) => {
                self.get_mut()
                    .error
                    .get_or_insert(Error::NativeReceive(error));
            }
            protocol::Notice::Send {
                peer, error, bytes, ..
            } => {
                for send in &mut self.get_mut().sends {
                    assert_eq!(peer, send.destination);
                    assert_eq!(error, send.expected);
                    assert_ne!(bytes, 0);
                    send.settled += 1;
                }
            }
            protocol::Notice::Diagnostic { detail, .. } => {
                self.get_mut()
                    .error
                    .get_or_insert(Error::Diagnostic(detail.clone()));
            }
            protocol::Notice::Closing(_, _) => {}
        }
    }

    fn certificate<const DOMAIN: u8>(
        self: Pin<&mut Self>,
        _: id::Handle<id::Driver<'d>, DOMAIN>,
        _: SocketAddr,
        error: &rustls::Error,
    ) {
        self.get_mut()
            .error
            .get_or_insert(Error::Certificate(error.clone()));
    }
}
