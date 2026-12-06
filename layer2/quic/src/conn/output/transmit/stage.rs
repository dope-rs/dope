use crate::security::crypto::error;
use std::time;

use crate::conn::wire::tls::ciphers::Update;
use crate::conn::{self, life::status::phase::Close, output};
use crate::stream;
use output::transmit::Admission;

pub(in crate::conn) fn exhaust<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
) {
    if !conn.protocol.handshake.keys.has_write() {
        conn.close_now();
        return;
    }
    let _ = conn.queue_close(Close::LocalTransport(conn::AEAD_LIMIT_REACHED));
}

pub(in crate::conn) fn prepare<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> Result<Option<(time::Duration, time::Duration)>, Admission<error::Dimensions>> {
    if conn.try_terminal(now)? {
        return Ok(None);
    }
    let keys = &conn.protocol.handshake.keys;
    let spaces = &conn.protocol.egress.recovery.spaces;
    let initial = keys.long.initial().is_some() && conn::Epoch::Initial.bind(spaces).is_exhausted();
    let hs = keys.long.handshake().is_some() && conn::Epoch::Handshake.bind(spaces).is_exhausted();
    let app = (keys.long.early().is_some() || keys.has_write())
        && conn::Epoch::Application.bind(spaces).is_exhausted();
    if initial || hs || app {
        conn.close_now();
        return Ok(None);
    }
    if conn.protocol.handshake.keys.long.is_exhausted() {
        exhaust(conn);
    }
    if !conn.protocol.handshake.keys.has_write() {
        return Ok(None);
    }
    let admitted = conn.try_pto()?;
    if conn.protocol.egress.lifecycle.state.is_closing() {
        return Ok(Some(admitted));
    }
    let pto = admitted.1;
    let done = conn.protocol.egress.lifecycle.handshake_confirmed;
    match conn.protocol.handshake.keys.prepare(done, now, pto) {
        Ok(()) => Ok(Some(admitted)),
        Err(Update::Timing(error)) => Err(Admission::Timing(conn.fail_timing(error))),
        Err(Update::Dimensions(error)) => {
            let _ = conn.queue_close(Close::LocalTransport(conn::INTERNAL_ERROR));
            Err(Admission::Protection(error))
        }
        Err(Update::AeadLimitReached) => {
            conn.close_now();
            Ok(None)
        }
        Err(error @ (Update::ConfidentialityLimit | Update::Key)) => {
            let code = if matches!(error, Update::ConfidentialityLimit) {
                conn::AEAD_LIMIT_REACHED
            } else {
                conn::KEY_UPDATE_ERROR
            };
            let _ = conn.queue_close(Close::LocalTransport(code));
            Ok(Some(admitted))
        }
        Err(Update::UnexpectedEpoch) => {
            let _ = conn.queue_close(Close::LocalTransport(conn::INTERNAL_ERROR));
            Ok(Some(admitted))
        }
    }
}
