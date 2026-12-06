use std::convert::Infallible;

use crate::errors::detail::Diagnostic;
use crate::stream::release;

pub(crate) struct Datagram<'a, I, P, E> {
    pub(crate) delivery: release::Bound<'a, I, E>,
    peer: P,
    pub(crate) wire_len: usize,
}

impl<'a, I: Copy, P: Copy, E: Sink<I, P>> Datagram<'a, I, P, E> {
    pub(crate) fn new(sink: &'a mut E, identity: I, peer: P, wire_len: usize) -> Self {
        Self {
            delivery: release::Bound::new(sink, identity),
            peer,
            wire_len,
        }
    }

    pub(in crate::conn) fn diagnostic(&mut self, detail: &Diagnostic) {
        if let Some(observer) = self.delivery.sink.packets() {
            observer.packet(self.peer, self.wire_len, detail);
        }
    }

    pub(in crate::conn) fn certificate(&mut self, error: &rustls::Error) {
        if let Some(observer) = self.delivery.sink.certificates() {
            observer.certificate(self.delivery.identity, self.peer, error);
        }
    }
}

pub trait Sink<I = (), P = ()>: release::Sink<I> {
    fn certificates(&mut self) -> Option<&mut impl Certificate<I, P>> {
        None::<&mut Infallible>
    }

    fn packets(&mut self) -> Option<&mut impl Packet<P>> {
        None::<&mut Infallible>
    }
}

pub trait Certificate<I, P> {
    fn certificate(&mut self, identity: I, peer: P, error: &rustls::Error);

    fn packets(&mut self) -> Option<&mut (impl Packet<P> + '_)> {
        None::<&mut Infallible>
    }
}

pub trait Packet<P> {
    fn packet(&mut self, peer: P, wire_len: usize, detail: &Diagnostic);
}

impl<I, P> Certificate<I, P> for Infallible {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        match *self {}
    }
}

impl<P> Packet<P> for Infallible {
    fn packet(&mut self, _: P, _: usize, _: &Diagnostic) {
        match *self {}
    }
}

impl<I, P, O: Certificate<I, P> + release::Sink<I>> Sink<I, P> for O {
    fn certificates(&mut self) -> Option<&mut impl Certificate<I, P>> {
        Some(self)
    }

    fn packets(&mut self) -> Option<&mut impl Packet<P>> {
        Certificate::packets(self)
    }
}

impl Sink for () {}
