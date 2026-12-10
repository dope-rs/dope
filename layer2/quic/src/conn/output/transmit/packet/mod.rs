use crate::conn::output::{Activity, AmpError, AmpSent, transmit::Admission};
use std::num::NonZero;

pub(super) mod emit;
pub(in crate::conn) mod records;
pub(crate) mod sealed;
pub(in crate::conn::output::transmit) mod seals;

pub(crate) fn admit<P>(
    activity: &Activity,
    bytes: NonZero<usize>,
    overhead: usize,
) -> Result<AmpSent, Admission<P>> {
    activity
        .plan_amp(bytes, overhead)
        .map_err(|error| match error {
            AmpError::Inner => Admission::Amplification { bytes },
            AmpError::Outer => Admission::OuterAmplification { bytes, overhead },
        })
}
