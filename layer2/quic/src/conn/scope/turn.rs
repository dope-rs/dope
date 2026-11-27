use std::time;

use crate::{conn, stream};
use conn::life::status;
use conn::scope;
use conn::stream::access;
use scope::path;

/// Time auth for one deterministic standalone mux turn.
#[repr(C)]
pub struct Turn<'conn, 'd, const DOMAIN: u8, B: stream::Recv> {
    inner: scope::Access<'conn, 'd, DOMAIN, B, true>,
    now: time::Instant,
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv> Turn<'conn, 'd, DOMAIN, B> {
    pub(crate) fn new(inner: scope::Access<'conn, 'd, DOMAIN, B, true>, now: time::Instant) -> Self {
        Self { inner, now }
    }

    pub fn streams(&mut self) -> access::Streams<'_, 'conn, 'd, DOMAIN, B, true> {
        self.inner.streams()
    }

    pub fn path(&mut self) -> path::Path<'_, 'd, DOMAIN, B, true> {
        self.inner.path()
    }

    pub fn lifecycle(&mut self) -> scope::Life<'_, 'd, DOMAIN, B, true> {
        self.inner.lifecycle()
    }

    pub fn security(&mut self) -> scope::Security<'_, 'd, DOMAIN, B, true, time::Instant> {
        scope::Security::raw(self.inner.machine, self.now)
    }

    pub fn view(&self) -> status::View<'_, 'd, DOMAIN, B> {
        self.inner.view()
    }
}
