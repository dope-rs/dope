use crate::errors::detail::Diagnostic;
use crate::stream::release;

pub trait Sink<I = (), P = ()>: release::Sink<I> {
    const DIAGNOSTICS: bool = false;

    fn certificate(&mut self, _identity: I, _peer: P, _error: &rustls::Error) {}

    fn diagnostic(&mut self, _peer: P, _wire_len: usize, _detail: &Diagnostic) {}
}

impl Sink for () {}
