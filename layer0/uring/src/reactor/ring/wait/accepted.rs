use dope_sys::{probe::Cause, table::token};

use crate::{
    Identity, ProbeFault, Ring,
    reactor::{
        ring::{Checked, wait},
        sq,
    },
};

#[must_use = "a live accept canary must reach its terminal completion"]
pub(in crate::reactor::ring) struct Accepted<'a, T: token::Codec> {
    ring: &'a mut Ring<T>,
    probe: Identity<T>,
}

impl<'a, T: token::Codec> Accepted<'a, T> {
    pub(in crate::reactor::ring) fn submit(
        ring: &'a mut Ring<T>,
        entry: &sq::Owned<T>,
        probe: Identity<T>,
    ) -> Result<(Self, Checked<T>), ProbeFault<T>> {
        let done = wait::run(ring, entry, probe)?;
        Ok((Self { ring, probe }, done))
    }

    pub(in crate::reactor::ring) fn cancel(self) -> Result<(), ProbeFault<T>> {
        let Self { ring, probe } = self;
        wait::cancel(ring, probe)?.canceled().map_err(Cause::Check)
    }
}
