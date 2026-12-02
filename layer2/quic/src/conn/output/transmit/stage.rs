use std::time;

use crate::conn::stream::{State, Streams};
use crate::conn::wire::tls::ciphers::Update;
use crate::conn::{self, life::status::phase::Close, output};
use crate::security::crypto;
use crate::stream;
use output::{control, transmit::Admission};

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(in crate::conn) fn exhaust_output_keys(&mut self) -> bool {
        if !self.handshake.keys.has_write() {
            self.close_now();
            return true;
        }
        let _ = self.queue_close(Close::LocalTransport(conn::AEAD_LIMIT_REACHED));
        false
    }

    pub(in crate::conn) fn snapshot_output(
        &mut self,
        work: usize,
        can_control: bool,
    ) -> Result<(), control::Admission> {
        let Streams {
            state:
                State {
                    transmit,
                    local_initiated: admit,
                    ..
                },
            ..
        } = &mut self.streams;
        transmit.snapshot(&mut self.control, work, can_control, admit)
    }

    pub(in crate::conn) fn prepare_output(
        &mut self,
        now: time::Instant,
    ) -> Result<Option<(time::Duration, time::Duration)>, Admission<crypto::Dimensions>> {
        if self.try_terminal(now)? {
            return Ok(None);
        }
        let keys = &self.handshake.keys;
        let spaces = &self.egress.recovery.spaces;
        let initial =
            keys.long.initial().is_some() && conn::Epoch::Initial.bind(spaces).is_exhausted();
        let hs =
            keys.long.handshake().is_some() && conn::Epoch::Handshake.bind(spaces).is_exhausted();
        let app = (keys.long.early().is_some() || keys.has_write())
            && conn::Epoch::Application.bind(spaces).is_exhausted();
        if initial || hs || app {
            self.close_now();
            return Ok(None);
        }
        if self.handshake.keys.long.is_exhausted() && self.exhaust_output_keys() {
            return Ok(None);
        }
        if !self.handshake.keys.has_write() {
            return Ok(None);
        }
        let admitted = self.try_pto()?;
        if self.is_closing() {
            return Ok(Some(admitted));
        }
        let pto = admitted.1;
        let done = self.egress.lifecycle.handshake_confirmed;
        match self.handshake.keys.prepare(done, now, pto) {
            Ok(()) => Ok(Some(admitted)),
            Err(Update::Timing(error)) => Err(Admission::Timing(self.fail_timing(error))),
            Err(Update::Dimensions(error)) => {
                let _ = self.queue_close(Close::LocalTransport(conn::INTERNAL_ERROR));
                Err(Admission::Protection(error))
            }
            Err(Update::AeadLimitReached) => {
                self.close_now();
                Ok(None)
            }
            Err(error @ (Update::ConfidentialityLimit | Update::Key)) => {
                let code = if matches!(error, Update::ConfidentialityLimit) {
                    conn::AEAD_LIMIT_REACHED
                } else {
                    conn::KEY_UPDATE_ERROR
                };
                let _ = self.queue_close(Close::LocalTransport(code));
                Ok(Some(admitted))
            }
            Err(Update::UnexpectedEpoch) => {
                let _ = self.queue_close(Close::LocalTransport(conn::INTERNAL_ERROR));
                Ok(Some(admitted))
            }
        }
    }
}
