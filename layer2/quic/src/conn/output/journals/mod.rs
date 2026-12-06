//! Demand-backed packet recovery journals.
use crate::conn::wire::crypto::tx::stores;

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

pub(in crate::conn::output) type Sent = Packet<(), ()>;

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

impl Sent {
    pub(in crate::conn::output) fn sealed(
        number: crate::security::crypto::op::Protected<crate::proto::recovery::numbers::Sealing>,
        transmission: Transmission,
        bytes_sent: NonZero<u16>,
        sent_time: time::Instant,
    ) -> Self {
        Self {
            transmission,
            pn: number.auth().protected(),
            bytes_sent,
            sent_time,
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
}

impl Demand {
    pub(in crate::conn::output) const fn counts(self) -> (Count, Count) {
        (self.controls, self.streams)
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
