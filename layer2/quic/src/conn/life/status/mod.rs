pub mod journal;
pub mod phase;
pub mod recovery;
pub mod routing;
pub(crate) mod schedule;

use crate::runtime::brand;

use std::{mem, time};

use dope::core::driver::schedule::clock;

use crate::conn;
use crate::conn::output::transmit::permit::{self, fit};
use crate::conn::stream::access;
use crate::stream;

/// A read-only view of a connection for the lifetime of its borrow.
pub struct View<
    'conn,
    'd,
    const DOMAIN: u8,
    B: stream::Recv = Vec<u8>,
> {
    connection: &'conn conn::Machine<'d, DOMAIN, B>,
}

/// Read-only endpoint inspection with no raw temporal output.
#[repr(transparent)]
pub struct Inspection<
    'conn,
    'd,
    const DOMAIN: u8 = 0,
    B: stream::Recv = Vec<u8>,
> {
    connection: &'conn conn::Machine<'d, DOMAIN, B>,
}

/// Read-only state bound to one exact driver time domain.
/// Temporal output retains the driver identity as a deadline.
#[repr(C)]
pub struct TemporalView<
    'conn,
    'clock,
    'd,
    const DOMAIN: u8,
    B: stream::Recv = Vec<u8>,
> {
    connection: &'conn conn::Machine<'d, DOMAIN, B>,
    now: clock::Moment<'clock>,
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv> View<'conn, 'd, DOMAIN, B> {
    pub(in crate::conn) fn new(conn: &'conn conn::Machine<'d, DOMAIN, B>) -> Self {
        Self { connection: conn }
    }

    pub fn lifecycle(&self) -> phase::State<'conn, 'd, DOMAIN, B> {
        phase::State::new(self.connection)
    }

    pub fn path(&self) -> routing::Path<'conn, 'd, DOMAIN, B> {
        routing::Path::new(self.connection)
    }

    pub fn recovery(&self) -> recovery::Metrics<'conn, 'd, DOMAIN, B> {
        recovery::Metrics::new(self.connection)
    }

    pub fn next_timer(&self) -> Option<time::Instant> {
        fit::timer_deadline(&permit::Permit::new(self.connection))
    }

    pub fn send_at(&self, ready_at: time::Instant) -> time::Instant {
        match self
            .connection
            .egress
            .cc
            .release()
            .or(self.connection.egress.activity.last_activity)
        {
            Some(at) => at.max(ready_at),
            None => ready_at,
        }
    }

    pub fn peer(&self) -> routing::Peer<'conn, 'd, DOMAIN, B> {
        routing::Peer::new(self.connection)
    }

    pub fn with_streams<R>(
        &self,
        read: impl for<'scope> FnOnce(access::View<'scope, 'scope, 'd, DOMAIN, B>) -> R,
    ) -> R {
        brand::Token::with_ref(self.connection, |brand, conn| {
            read(access::View::new(conn, brand))
        })
    }

    pub fn journal(&self) -> journal::Backing {
        journal::Backing::new(self.connection)
    }

    pub(crate) fn permit(&self) -> permit::Permit<'conn, 'd, DOMAIN, B> {
        permit::Permit::new(self.connection)
    }
}

impl<'conn, 'd, const DOMAIN: u8, B: stream::Recv>
    Inspection<'conn, 'd, DOMAIN, B>
{
    pub(in crate::conn) fn new(conn: &'conn conn::Machine<'d, DOMAIN, B>) -> Self {
        Self { connection: conn }
    }

    pub fn lifecycle(&self) -> phase::State<'conn, 'd, DOMAIN, B> {
        phase::State::new(self.connection)
    }

    /// Number of application DATAGRAM payloads queued for packet construction.
    pub fn tx_queued(&self) -> usize {
        self.connection.egress.datagrams.pending_datagrams.len()
    }

    pub fn recovery(&self) -> recovery::Metrics<'conn, 'd, DOMAIN, B> {
        recovery::Metrics::new(self.connection)
    }

    pub fn with_streams<R>(
        &self,
        read: impl for<'scope> FnOnce(access::View<'scope, 'scope, 'd, DOMAIN, B>) -> R,
    ) -> R {
        brand::Token::with_ref(self.connection, |brand, conn| {
            read(access::View::new(conn, brand))
        })
    }
}

impl<'conn, 'clock, 'd, const DOMAIN: u8, B: stream::Recv>
    TemporalView<'conn, 'clock, 'd, DOMAIN, B>
{
    pub(in crate::conn) fn new(
        conn: &'conn conn::Machine<'d, DOMAIN, B>,
        now: clock::Moment<'clock>,
    ) -> Self {
        Self {
            connection: conn,
            now,
        }
    }

    /// Earliest exact proto or app wakeup.
    pub fn deadline(&self) -> Option<clock::Deadline<'clock>> {
        schedule::deadline(self.connection, self.now.into_raw(), true)
            .map(|at| self.now.deadline_at(at))
    }
}

const _: () = {
    assert!(mem::size_of::<View<'static, 'static, 0>>() == mem::size_of::<&conn::Machine<'static, 0, Vec<u8>>>());
    assert!(
        mem::size_of::<Inspection<'static, 'static, 0>>() == mem::size_of::<&conn::Machine<'static, 0, Vec<u8>>>()
    );
    assert!(!mem::needs_drop::<Inspection<'static, 'static, 0>>());
    assert!(
        mem::size_of::<TemporalView<'static, 'static, 'static, 0>>()
            == mem::size_of::<(&conn::Machine<'static, 0, Vec<u8>>, time::Instant)>()
    );
    assert!(!mem::needs_drop::<TemporalView<'static, 'static, 'static, 0>>());
};
