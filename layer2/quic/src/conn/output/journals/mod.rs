//! Demand-backed packet recovery journals.
use crate::conn::{
    self,
    output::{self, cc},
    wire::{crypto::tx::stores, path},
};
use crate::proto::recovery::{numbers, pmtud};
use crate::security::crypto::op;
use crate::stream;

pub(in crate::conn::output) use window::Window;

pub(super) mod controls;
pub(in crate::conn::output) mod stack;
pub(in crate::conn) mod streams;
pub(in crate::conn) mod table;

pub(in crate::conn) mod pools;
mod window;

use crate::conn::output::Count;
use crate::wire::packet::header;
use std::{mem, num::NonZero, time};

/// Carrier upper bounds derived from one bounded packet plan.
#[derive(Clone, Copy)]
pub(in crate::conn) struct Demand {
    pub(in crate::conn) controls: Count,
    pub(in crate::conn) streams: Count,
}

impl Demand {
    pub(in crate::conn) const ZERO: Self = Self {
        controls: Count::ZERO,
        streams: Count::ZERO,
    };
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::conn::output) struct Transmission(u8);

pub(in crate::conn) struct Packet<C = Carriers, K = Option<stores::Key>> {
    pub(in crate::conn::output) transmission: Transmission,
    pub(in crate::conn::output::journals) carriers: C,
    pub(in crate::conn::output) pn: header::Number,
    pub(in crate::conn::output) sent_time: time::Instant,
    pub(in crate::conn::output) bytes_sent: NonZero<u16>,
    pub(in crate::conn::output) crypto: K,
}

pub(in crate::conn) struct Carriers {
    controls: stack::Head<controls::Tag>,
    streams: stack::Head<streams::Tag>,
}

impl Packet {
    fn flight(&self) -> u32 {
        if self.transmission.is_flight() {
            u32::from(self.bytes_sent.get())
        } else {
            0
        }
    }
}

impl Packet<(), ()> {
    pub(in crate::conn::output) fn sealed(
        number: op::Protected<numbers::Sealing>,
        tx: Transmission,
        bytes: NonZero<u16>,
        now: time::Instant,
    ) -> Self {
        Self {
            transmission: tx,
            pn: number.auth().protected(),
            bytes_sent: bytes,
            sent_time: now,
            carriers: (),
            crypto: (),
        }
    }

    fn tracked(&self, crypto: Option<stores::Key>) -> Packet {
        Packet {
            transmission: self.transmission,
            pn: self.pn,
            bytes_sent: self.bytes_sent,
            sent_time: self.sent_time,
            carriers: Carriers {
                controls: stack::Head::new(),
                streams: stack::Head::new(),
            },
            crypto,
        }
    }

    pub(in crate::conn::output) fn commit<
        K: numbers::Space,
        const DOMAIN: u8,
        B: stream::Recv,
        const TRACKED: usize,
        const CLOSE: bool,
        const PTO: bool,
        const QUEUED: bool,
    >(
        self,
        conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
        ack: numbers::AckCommit,
        route: path::OutputRoute,
        pmtu: Option<pmtud::Probe>,
        amp: output::AmpSent,
    ) {
        use output::Consumption;

        let included = ack.is_included();
        ack.apply(&mut conn.receive.packet_numbers);
        let number = self.pn;
        let now = self.sent_time;
        let bytes = usize::from(self.bytes_sent.get());
        let tx = self.transmission;
        let flight = tx.is_flight();
        if flight && tx.is_eliciting() {
            let space = K::EPOCH.bind_mut(&mut conn.protocol.egress.recovery.spaces);
            space.time_of_last_ack_eliciting = Some(now);
        }
        let outer = conn.protocol.egress.activity.commit_amp(amp);
        let probe = if flight
            && let Some(size) = pmtu
            && let Some(packet) = cc::Packet::from_epoch(K::EPOCH, number)
        {
            Some((packet, size))
        } else {
            None
        };
        conn.protocol
            .egress
            .cc
            .packet_sent(bytes as u64, flight, now, probe);
        if PTO {
            match conn.protocol.egress.recovery.probe.allowance.consume() {
                Consumption::Exhausted | Consumption::Drained => {
                    conn.protocol.egress.recovery.probe.epoch = None;
                }
                Consumption::Remaining => {}
            }
        }
        if tx.is_eliciting()
            && !conn
                .protocol
                .egress
                .activity
                .ack_eliciting_sent_since_last_receive
        {
            conn.protocol.egress.activity.last_activity = Some(now);
            conn.protocol
                .egress
                .activity
                .ack_eliciting_sent_since_last_receive = true;
        }
        if CLOSE {
            conn.protocol.egress.lifecycle.close_sent();
        }
        if K::EPOCH == conn::Epoch::Application && included {
            conn.protocol.handshake.keys.confirm();
        }
        let effects =
            conn.protocol
                .path
                .transmit(route.path(), bytes, outer, &conn.protocol.control);
        conn.peer.reconcile.merge(effects);
        if QUEUED && tx.is_eliciting() {
            conn.protocol.egress.datagrams.pop_front();
        }
    }
}

impl Transmission {
    const EARLY_DATA: u8 = 1 << 0;
    const ACK_ELICITING: u8 = 1 << 1;
    const IN_FLIGHT: u8 = 1 << 2;
    const ACK_AFTER: u8 = 1 << 3;

    pub(in crate::conn::output) fn new(early: bool, elicits: bool, flight: bool) -> Self {
        Self(
            (u8::from(early) * Self::EARLY_DATA)
                | (u8::from(elicits) * Self::ACK_ELICITING)
                | (u8::from(flight) * Self::IN_FLIGHT),
        )
    }

    pub(in crate::conn::output) fn is_early(self) -> bool {
        self.0 & Self::EARLY_DATA != 0
    }

    pub(in crate::conn::output) fn is_eliciting(self) -> bool {
        self.0 & Self::ACK_ELICITING != 0
    }

    pub(in crate::conn::output) fn is_flight(self) -> bool {
        self.0 & Self::IN_FLIGHT != 0
    }

    pub(in crate::conn::output) fn has_after(self) -> bool {
        self.0 & Self::ACK_AFTER != 0
    }

    pub(in crate::conn::output::journals) fn mark_after(&mut self) {
        self.0 |= Self::ACK_AFTER;
    }
}

const _: () = {
    assert!(mem::size_of::<Demand>() == 4);
    assert!(mem::size_of::<Transmission>() == 1);
    assert!(mem::size_of::<Packet>() == 40);
};
