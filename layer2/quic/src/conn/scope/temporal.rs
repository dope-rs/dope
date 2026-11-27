use dope::core::driver::schedule::clock;
use crate::{conn, stream};
use conn::life::{datagram, status};
use conn::scope;
use conn::stream::access;
use scope::path;

/// Connection auth bound to one exact driver observation.
#[repr(C)]
pub struct Temporal<'conn, 'clock, 'd, const DOMAIN: u8, B: stream::Recv> {
    inner: scope::Access<'conn, 'd, DOMAIN, B, true>,
    now: clock::Moment<'clock>,
}

impl<'conn, 'clock, 'd, const DOMAIN: u8, B: stream::Recv>
    Temporal<'conn, 'clock, 'd, DOMAIN, B>
{
    pub(crate) fn new(
        inner: scope::Access<'conn, 'd, DOMAIN, B, true>,
        now: clock::Moment<'clock>,
    ) -> Self {
        Self { inner, now }
    }

    pub fn streams(&mut self) -> access::Streams<'_, 'conn, 'd, DOMAIN, B, true> {
        self.inner.streams()
    }

    pub fn datagrams(&mut self) -> datagram::Datagrams<'_, 'd, DOMAIN, B, true> {
        self.inner.datagrams()
    }

    pub fn path(&mut self) -> path::Path<'_, 'd, DOMAIN, B, true> {
        self.inner.path()
    }

    pub fn lifecycle(&mut self) -> scope::Life<'_, 'd, DOMAIN, B, true> {
        self.inner.lifecycle()
    }

    pub fn security(&mut self) -> scope::Security<'_, 'd, DOMAIN, B, true, clock::Moment<'clock>> {
        scope::Security {
            machine: self.inner.machine,
            time: self.now,
        }
    }

    pub fn view(&self) -> status::TemporalView<'_, 'clock, 'd, DOMAIN, B> {
        status::TemporalView::new(self.inner.machine, self.now)
    }
}
