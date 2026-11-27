pub(in crate::conn::output::transmit) mod plan;
pub(in crate::conn::output::transmit) mod seals;

use super::{Admission, Destination};
use crate::conn::output;
use plan::Body;
use std::num::NonZero;

pub(super) fn record<const EFFECTS: usize, const INSPECT: bool, B: crate::stream::Recv>(
    records: Option<output::journals::Reserve<'_, '_, B>>,
    crypto: Option<crate::conn::wire::crypto::tx::Prepared<'_>>,
    plan: &Body,
    now: std::time::Instant,
) -> (super::Effects, bool) {
    let (controls, streams) = match &records {
        Some(records) => (records.controls(), records.streams()),
        None => (&[][..], &[][..]),
    };
    let done = INSPECT
        && controls
            .iter()
            .any(|record| record.kind() == crate::wire::frame::Kind::HandshakeDone);
    let effects = if EFFECTS != 0 {
        super::Effects::packet(plan, controls, streams, crypto.is_some())
    } else {
        super::Effects::EMPTY
    };
    let crypto = crypto.map(crate::conn::wire::crypto::tx::Prepared::commit);
    if let Some(records) = records {
        records.commit(
            output::journals::Transmission::new(
                plan.flags.is_early(),
                plan.flags.is_eliciting(),
                plan.flags.is_in_flight(),
            ),
            now,
            plan.bytes,
            crypto,
        );
    }
    (effects, done)
}

pub(super) fn admit<P>(
    activity: &output::Activity,
    destination: Destination,
    bytes: NonZero<usize>,
) -> Result<output::AmpSent, Admission<P>> {
    if let Some(peer) = destination.network() {
        dope::core::io::datagram::payload::try_extent(peer.addr(), bytes, peer.overhead())
            .map_err(|cause| Admission::Datagram(crate::proto::datagram::Error::Extent(cause)))?;
    }
    let overhead = destination.overhead();
    activity
        .plan_amp(bytes, overhead)
        .map_err(|error| match error {
            output::AmpError::Inner => Admission::Amplification { bytes },
            output::AmpError::Outer => Admission::OuterAmplification { bytes, overhead },
        })
}
