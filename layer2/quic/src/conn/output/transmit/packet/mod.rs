pub(crate) mod raw;
pub(in crate::conn::output::transmit) mod seals;

use super::Admission;
use crate::conn::output;
use std::num::NonZero;

pub(in crate::conn) fn admit<P>(
    activity: &output::Activity,

    bytes: NonZero<usize>,
    overhead: usize,
) -> Result<output::AmpSent, Admission<P>> {
    activity
        .plan_amp(bytes, overhead)
        .map_err(|error| match error {
            output::AmpError::Inner => Admission::Amplification { bytes },
            output::AmpError::Outer => Admission::OuterAmplification { bytes, overhead },
        })
}
