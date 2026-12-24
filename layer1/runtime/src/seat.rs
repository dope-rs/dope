use dope::random;
use std::io;

/// what a worker is started with
#[non_exhaustive]
pub struct Seat<'run> {
    pub share: crate::Share,
    pub seed: random::Seed,
    pub ready: crate::Ready<'run>,
    pub stop: &'run io::PipeReader,
}
