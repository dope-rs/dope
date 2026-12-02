use std::time;

use crate::conn;
use crate::conn::output::transmit::permit::{earliest, fit};
use crate::stream;

/// Canonical scheduler projection for one connection.
pub(crate) fn deadline<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    now: time::Instant,
    send: bool,
) -> Option<time::Instant> {
    let retry = conn.output_retry_at(now);
    deadline_with_retry(conn, now, send, retry)
}

/// Reuses the retry projection from this same connection's reconciliation.
pub(crate) fn deadline_with_retry<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    now: time::Instant,
    send: bool,
    retry: Option<time::Instant>,
) -> Option<time::Instant> {
    if conn.egress.lifecycle.state == crate::conn::State::Closed {
        return Some(now);
    }
    if conn.is_closing() {
        let terminal = Some(conn.egress.lifecycle.deadline.unwrap_or(now));
        return earliest(
            terminal,
            if send {
                conn.output_deadline(now)
            } else {
                None
            },
        );
    }
    let recovery = fit::timer_deadline(conn);
    let path = conn.path.output_deadline();
    let output = if send {
        conn.output_deadline(now)
    } else {
        None
    };
    let next = earliest(earliest(recovery, path), earliest(output, retry));
    earliest(next, conn.deadline())
}
