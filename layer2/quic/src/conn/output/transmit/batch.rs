use crate::conn::output::transmit::permit;
use crate::conn::output::{control::encode, transmit};
use crate::conn::stream::state::{receive, transmit::log::journal};
use crate::conn::wire::packet;
use crate::wire::{packet as wire_packet, packet::kind, stream::Initiator};
use crate::{conn, stream};
use o3::depot::array;
use std::{net::SocketAddr, time};

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(crate) fn fill_output<S: packet::Sink<RANGE>, const TARGETS: usize, const RANGE: usize>(
        &mut self,
        sink: &mut S,
        active: &S::Destination,
        now: time::Instant,
        packets: usize,
        max_len: usize,
        targets: &mut [Option<SocketAddr>; TARGETS],
    ) -> Result<(), transmit::Error> {
        let pto = match self.prepare_output(now) {
            Ok(pto) => pto,
            Err(transmit::Admission::Timing(error)) => {
                return Err(transmit::Error::Timing(error));
            }
            Err(error) => return Err(transmit::Error::Admission(error.into_error())),
        };
        match self.egress.lifecycle.state {
            conn::State::Draining | conn::State::Closed => return Ok(()),
            conn::State::Closing => {
                if self.egress.lifecycle.deadline.is_none() {
                    self.try_terminal(now).map_err(transmit::Error::Timing)?;
                }
                if packets != 0 && self.egress.lifecycle.close().is_some() {
                    let mtu = max_len.min(self.egress.cc.metrics().current_mtu() as usize);
                    if let Some(max) = self.output_send_limit(mtu) {
                        let mut controls = array::Vec::<encode::Written, 0>::new();
                        let mut streams = array::Vec::<journal::Entry, 0>::new();
                        match super::packet::raw::emit::<
                            false,
                            0,
                            true,
                            false,
                            false,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            max,
                            now,
                            [],
                            [],
                            targets,
                        ) {
                            Ok(Some(_)) => {}
                            Ok(None) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                }
                return Ok(());
            }
            conn::State::Handshaking | conn::State::Established => {}
        }
        let packets = match self.handshake.keys.write() {
            Some(key) => key.limit(packets),
            None => packets,
        };
        if let Err(error) = self
            .egress
            .derived
            .reconcile(&mut self.path, &mut self.control)
        {
            return Err(transmit::Admission::from(error).into());
        }
        let work = packets
            .min(conn::MAX_BATCH_PACKETS)
            .saturating_mul(conn::PACKET_CONTROL_CAPACITY);
        if let Err(error) = self.control.reconcile_probes(work) {
            return Err(transmit::Admission::from(error).into());
        }
        let can_control = self.output_can_stream_control();
        let work = if can_control { work } else { 0 };
        if let Err(error) =
            receive::control::drain(&mut self.streams.state, &mut self.control, work)
        {
            return Err(transmit::Admission::from(error).into());
        }
        let last = self.egress.activity.last_activity;
        let mut sent = false;
        let mtu = max_len.min(self.egress.cc.metrics().current_mtu() as usize);
        let mut left = packets;
        let mut hs_done = false;
        let mut controls = array::Vec::<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>::new();
        let mut streams = array::Vec::<journal::Entry, { conn::PACKET_STREAM_CAPACITY }>::new();

        let result: Result<bool, transmit::Admission> = 'fill: {
            if let Err(error) = self.snapshot_output(work, can_control) {
                break 'fill Err(error.into());
            }
            if left != 0 && self.egress.recovery.probe.allowance.is_armed() {
                let keys = &self.handshake.keys;
                let count = match self.egress.recovery.probe.epoch {
                    Some(conn::Epoch::Initial) => match keys.long.initial() {
                        Some(key) => key.limit(left),
                        None => left,
                    },
                    Some(conn::Epoch::Handshake) => match keys.long.handshake() {
                        Some(key) => key.limit(left),
                        None => left,
                    },
                    Some(conn::Epoch::Application) if !keys.has_write() => {
                        match keys.long.early() {
                            Some(key) => key.limit(left),
                            None => left,
                        }
                    }
                    _ => left,
                };
                let floor = left - count;
                while left != floor && self.egress.recovery.probe.allowance.is_armed() {
                    let Some(epoch) = self.egress.recovery.probe.epoch else {
                        break;
                    };
                    if !permit::fit::can_probe(self, epoch) {
                        break;
                    }
                    let Some(max) = self.output_send_limit(mtu) else {
                        break;
                    };
                    let emitted = match epoch {
                        conn::Epoch::Initial => super::packet::raw::emit::<
                            true,
                            { wire_packet::LONG_INITIAL },
                            false,
                            true,
                            false,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            max,
                            now,
                            [],
                            [],
                            targets,
                        ),
                        conn::Epoch::Handshake => super::packet::raw::emit::<
                            true,
                            { wire_packet::LONG_HANDSHAKE },
                            false,
                            true,
                            false,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            max,
                            now,
                            [],
                            [],
                            targets,
                        ),
                        conn::Epoch::Application if self.handshake.keys.has_write() => {
                            super::packet::raw::emit::<
                                false,
                                0,
                                false,
                                true,
                                false,
                                false,
                                false,
                                DOMAIN,
                                B,
                                TRACKED,
                                _,
                                _,
                                _,
                                _,
                                RANGE,
                                TARGETS,
                                _,
                            >(
                                self,
                                sink,
                                &mut controls,
                                &mut streams,
                                active,
                                max,
                                now,
                                [],
                                [],
                                targets,
                            )
                        }
                        conn::Epoch::Application => super::packet::raw::emit::<
                            true,
                            { wire_packet::LONG_ZERO_RTT },
                            false,
                            true,
                            false,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            max,
                            now,
                            [],
                            [],
                            targets,
                        ),
                    };
                    match emitted {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => break 'fill Err(error),
                    }
                    sent = true;
                    left -= 1;
                }
                if left != 0 && left == floor {
                    break 'fill Ok(true);
                }
            }

            if let Some(key) = self.handshake.keys.long.initial() {
                let floor = left - key.limit(left);
                while left != floor {
                    let Some(intent) = self.output_plan_crypto::<kind::Initial>(now) else {
                        break;
                    };
                    let Some(max) = self.output_send_limit(mtu) else {
                        break;
                    };
                    let emitted = match intent {
                        permit::CryptoIntent::AckOnly => super::packet::raw::emit::<
                            true,
                            { wire_packet::LONG_INITIAL },
                            false,
                            false,
                            true,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            max,
                            now,
                            [],
                            [],
                            targets,
                        ),
                        permit::CryptoIntent::CongestionControlledPacket => {
                            super::packet::raw::emit::<
                                true,
                                { wire_packet::LONG_INITIAL },
                                false,
                                false,
                                false,
                                false,
                                false,
                                DOMAIN,
                                B,
                                TRACKED,
                                _,
                                _,
                                _,
                                _,
                                RANGE,
                                TARGETS,
                                _,
                            >(
                                self,
                                sink,
                                &mut controls,
                                &mut streams,
                                active,
                                max,
                                now,
                                [],
                                [],
                                targets,
                            )
                        }
                    };
                    match emitted {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => break 'fill Err(error),
                    }
                    sent = true;
                    left -= 1;
                    self.egress.lifecycle.sent_initial = true;
                }
                if left != 0 && left == floor {
                    break 'fill Ok(true);
                }
            }

            if left != 0
                && !self.handshake.keys.has_write()
                && let Some(key) = self.handshake.keys.long.early()
            {
                let floor = left - key.limit(left);
                while left != floor && self.output_can_send(now) {
                    let Some(max) = self.output_send_limit(mtu) else {
                        break;
                    };
                    match super::packet::raw::emit::<
                        true,
                        { wire_packet::LONG_ZERO_RTT },
                        false,
                        false,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        self,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ) {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => break 'fill Err(error),
                    }
                    sent = true;
                    left -= 1;
                }
                if left != 0 && left == floor {
                    break 'fill Ok(true);
                }
            }

            if let Some(key) = self.handshake.keys.long.handshake() {
                let floor = left - key.limit(left);
                while left != floor {
                    let Some(intent) = self.output_plan_crypto::<kind::Handshake>(now) else {
                        break;
                    };
                    let Some(max) = self.output_send_limit(mtu) else {
                        break;
                    };
                    let emitted = match intent {
                        permit::CryptoIntent::AckOnly => super::packet::raw::emit::<
                            true,
                            { wire_packet::LONG_HANDSHAKE },
                            false,
                            false,
                            true,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            max,
                            now,
                            [],
                            [],
                            targets,
                        ),
                        permit::CryptoIntent::CongestionControlledPacket => {
                            super::packet::raw::emit::<
                                true,
                                { wire_packet::LONG_HANDSHAKE },
                                false,
                                false,
                                false,
                                false,
                                false,
                                DOMAIN,
                                B,
                                TRACKED,
                                _,
                                _,
                                _,
                                _,
                                RANGE,
                                TARGETS,
                                _,
                            >(
                                self,
                                sink,
                                &mut controls,
                                &mut streams,
                                active,
                                max,
                                now,
                                [],
                                [],
                                targets,
                            )
                        }
                    };
                    match emitted {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => break 'fill Err(error),
                    }
                    sent = true;
                    left -= 1;
                }
                if left != 0 && left == floor {
                    break 'fill Ok(true);
                }
            }

            if self.handshake.keys.has_write() {
                for _ in 0..4096u32 {
                    if left == 0 {
                        break;
                    }
                    let Some(intent) = self.output_plan_one_rtt(now) else {
                        break;
                    };
                    if intent == permit::AppIntent::CongestionControlledDatagram {
                        break;
                    }
                    let Some(ceiling) = self.output_send_limit(mtu) else {
                        break;
                    };
                    let emitted = match intent {
                        permit::AppIntent::AckOnly => super::packet::raw::emit::<
                            false,
                            0,
                            false,
                            false,
                            true,
                            false,
                            false,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            self,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            ceiling,
                            now,
                            [],
                            [],
                            targets,
                        ),
                        permit::AppIntent::CongestionControlledPacket => {
                            let Some(pn) = conn::Epoch::Application
                                .bind(&self.egress.recovery.spaces)
                                .next()
                            else {
                                break;
                            };
                            super::packet::raw::emit::<
                                false,
                                0,
                                false,
                                false,
                                false,
                                false,
                                true,
                                DOMAIN,
                                B,
                                TRACKED,
                                _,
                                _,
                                _,
                                _,
                                RANGE,
                                TARGETS,
                                _,
                            >(
                                self,
                                sink,
                                &mut controls,
                                &mut streams,
                                active,
                                ceiling,
                                now,
                                [],
                                [pn],
                                targets,
                            )
                        }
                        permit::AppIntent::CongestionControlledDatagram => break,
                    };
                    let (done, flight) = match emitted {
                        Ok(Some(outcome)) => outcome,
                        Ok(None) => break,
                        Err(error) => break 'fill Err(error),
                    };
                    sent = true;
                    left -= 1;
                    hs_done |= done;
                    if intent == permit::AppIntent::CongestionControlledPacket && !flight {
                        break;
                    }
                }

                let payload = self.datagram_max_payload();
                while left != 0 {
                    let Some(data) = self.egress.datagrams.pending_datagrams.front() else {
                        break;
                    };
                    if match payload {
                        Some(max) => data.len() > max,
                        None => true,
                    } {
                        self.egress.datagrams.pop_front();
                        left -= 1;
                        continue;
                    }
                    if !self.output_can_send(now) || !self.output_can_track() {
                        break;
                    }
                    let Some(max) = self.output_send_limit(mtu) else {
                        break;
                    };
                    match super::packet::raw::emit::<
                        false,
                        0,
                        false,
                        false,
                        false,
                        true,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        self,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ) {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => break 'fill Err(error),
                    }
                    sent = true;
                    left -= 1;
                }

                if left != 0
                    && self
                        .receive
                        .packet_numbers
                        .is_ack_ready::<kind::OneRtt>(now)
                    && let Some(max) = self.output_send_limit(mtu)
                {
                    match super::packet::raw::emit::<
                        false,
                        0,
                        false,
                        false,
                        true,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        self,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ) {
                        Ok(Some(_)) => {
                            sent = true;
                            left -= 1;
                        }
                        Ok(None) => {}
                        Err(error) => break 'fill Err(error),
                    }
                }
                if left != 0
                    && let Some(probe) = self.output_next_probe()
                    && self.output_can_send(now)
                    && let Some(max) = self.output_send_limit(max_len)
                {
                    match super::packet::raw::emit::<
                        false,
                        0,
                        false,
                        false,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        self,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [probe],
                        [],
                        targets,
                    ) {
                        Ok(Some(_)) => {
                            sent = true;
                        }
                        Ok(None) => {}
                        Err(error) => break 'fill Err(error),
                    }
                }
            }
            break 'fill Ok(false);
        };

        if hs_done && matches!(self.peer.local, Initiator::Server) {
            self.discard_epoch(conn::Epoch::Handshake);
        }
        let timing = if sent {
            let changed = last != self.egress.activity.last_activity;
            self.try_timers(now, changed, pto)
        } else {
            Ok(())
        };
        match (result, timing) {
            (Ok(exhausted), Ok(())) => {
                if exhausted {
                    self.exhaust_output_keys();
                }
                Ok(())
            }
            (Err(cause), Ok(())) => Err(transmit::Error::Admission(cause)),
            (Ok(_), Err(timing)) => Err(transmit::Error::Timing(timing)),
            (Err(cause), Err(timing)) => Err(transmit::Error::Finalize {
                admission: cause,
                timing,
            }),
        }
    }
}
