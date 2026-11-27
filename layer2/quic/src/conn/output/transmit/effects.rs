use crate::conn::{
    self,
    output::{
        self, cc,
        control::{self, encode},
        transmit::packet::plan::Body,
    },
    stream::state::transmit::log::journal::Entry,
    wire::{path, tls::ciphers},
};
use crate::proto::recovery::numbers;
use std::{mem, time};

/// Bitset describing frames committed by one output operation.
///
/// Values come from admitted packet records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(transparent)]
pub struct Effects(u8);

impl Effects {
    pub const ACK: Self = Self(1 << 0);
    pub const CRYPTO: Self = Self(1 << 1);
    pub const CONTROL: Self = Self(1 << 2);
    pub const STREAM: Self = Self(1 << 3);
    pub const DATAGRAM: Self = Self(1 << 4);
    pub const CLOSE: Self = Self(1 << 5);
    pub const PROBE: Self = Self(1 << 6);
    pub const FRESH_STREAM: Self = Self(1 << 7);

    pub(super) const EMPTY: Self = Self(0);

    pub const fn contains(self, effects: Self) -> bool {
        self.0 & effects.0 == effects.0
    }

    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub(super) fn insert(&mut self, effects: Self) {
        self.0 |= effects.0;
    }

    pub(super) fn packet(
        plan: &Body,
        controls: &[encode::Written],
        streams: &[Entry],
        has_crypto: bool,
    ) -> Self {
        let mut effects = Self::EMPTY;
        if plan.flags.ack.is_included() {
            effects.insert(Self::ACK);
        }
        if has_crypto {
            effects.insert(Self::CRYPTO);
        }
        if !controls.is_empty() {
            effects.insert(Self::CONTROL);
        }
        if !streams.is_empty() {
            effects.insert(Self::STREAM);
        }
        if streams
            .iter()
            .any(|delivery| matches!(delivery, Entry::Fresh(_)))
        {
            effects.insert(Self::FRESH_STREAM);
        }
        if plan.flags.is_datagram() {
            effects.insert(Self::DATAGRAM);
        }
        if plan.flags.is_close() {
            effects.insert(Self::CLOSE);
        }
        if plan.flags.is_pto_probe() {
            effects.insert(Self::PROBE);
        }
        effects
    }
}

pub(super) fn commit(
    egress: &mut output::Egress,
    keys: &mut ciphers::State,
    received: &mut numbers::Spaces,
    path: &mut path::State,
    control: &control::Pending,
    reconcile: &mut conn::Effects,
    plan: &mut Body,
    number: crate::security::crypto::op::Protected<numbers::Sealing>,
    amp: output::AmpSent,
    now: time::Instant,
) {
    use output::Consumption;

    let queued = plan.is_queued();
    let ack = plan.flags.ack.take();
    let included = ack.is_included();
    ack.apply(received);
    let epoch = plan.epoch;
    let number = number.auth().protected();
    let flight = plan.flags.is_in_flight();
    if flight && plan.flags.is_eliciting() {
        let space = epoch.bind_mut(&mut egress.recovery.spaces);
        space.time_of_last_ack_eliciting = Some(now);
    }
    let outer_bytes = egress.activity.commit_amp(amp);
    let bytes = plan.bytes as u64;
    let probe = if flight {
        plan.path
            .pmtud_probe
            .and_then(|size| cc::Packet::from_epoch(epoch, number).map(|packet| (packet, size)))
    } else {
        None
    };
    egress.cc.packet_sent(bytes, flight, now, probe);
    if plan.flags.is_pto_probe() {
        match egress.recovery.probe.allowance.consume() {
            Consumption::Exhausted | Consumption::Drained => {
                egress.recovery.probe.epoch = None;
            }
            Consumption::Remaining => {}
        }
    }
    if plan.flags.is_eliciting() && !egress.activity.ack_eliciting_sent_since_last_receive {
        egress.activity.last_activity = Some(now);
        egress.activity.ack_eliciting_sent_since_last_receive = true;
    }
    if plan.flags.is_close() {
        egress.lifecycle.close_sent();
    }
    if epoch == conn::Epoch::Application && included {
        keys.confirm();
    }
    let effects = path.transmit(plan.path.route.path(), plan.bytes, outer_bytes, control);
    reconcile.merge(effects);
    if queued {
        egress.datagrams.pop_front();
    }
}

const _: () = assert!(mem::size_of::<Effects>() == 1);
