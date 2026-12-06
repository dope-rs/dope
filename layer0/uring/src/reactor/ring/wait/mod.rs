pub(crate) use accepted::Accepted;
use dope_sys::{
    io::reactor::{
        complete::{Head as _, Inspect as _, Record as _},
        submit,
        submit::Ready as _,
    },
    probe::{Cause, Outcome as _},
    ring::{Access as _, Complete as _, enter::Enter as _},
    table::token,
};
pub(crate) use listener::Listener;
pub(crate) use range::Range;
pub(crate) use recover::Recover;
pub(crate) use released::Released;

use crate::{
    Observed, Ring,
    reactor::{
        cq,
        ring::{Checked, Identity, ProbeFault},
        sq,
    },
};

mod accepted;
mod listener;
mod range;
mod recover;
mod released;

pub struct Waiting<S, T: token::Codec> {
    pub(super) state: S,
    pub(super) probe: Identity<T>,
}

pub(super) fn run<T: token::Codec>(
    ring: &mut Ring<T>,
    entry: &sq::Owned<T>,
    probe: Identity<T>,
) -> Result<Checked<T>, ProbeFault<T>> {
    submit(ring, entry, probe)?;
    next(ring, probe)
}

pub(super) fn submit<T: token::Codec>(
    ring: &mut Ring<T>,
    entry: &sq::Owned<T>,
    probe: Identity<T>,
) -> Result<(), ProbeFault<T>> {
    use submit::raw::Vacancy as _;
    reserve(ring, probe)?.prepare(entry).push();
    Ok(())
}

pub(super) fn reserve<T: token::Codec>(
    ring: &mut Ring<T>,
    probe: Identity<T>,
) -> Result<sq::raw::Vacancy<'_, T>, ProbeFault<T>> {
    let mapped = &mut ring.mapped;
    match sq::raw::Queue::new(&mut mapped.sq).try_take() {
        Ok(vacancy) => Ok(vacancy),
        Err(submit) => Err(Cause::Residual {
            probe,
            submit: submit.into(),
            complete: cq::Queue::<T>::new(&mut mapped.completion).available(),
        }),
    }
}

pub(super) fn acknowledge<T: token::Codec>(
    ring: &mut Ring<T>,
    probe: Identity<T>,
    reported: Observed<T>,
) -> Result<(), ProbeFault<T>> {
    let mut queue = ring.completion();
    let head = queue.front().ok_or(Cause::Missing(probe))?;
    let parts = head.parts();
    let observed = Observed::new(parts.token, parts.outcome, parts.flags);
    if observed != reported {
        return Err(Cause::Unexpected { probe, observed });
    }
    head.commit();
    Ok(())
}

pub(super) fn next<T: token::Codec>(
    ring: &mut Ring<T>,
    probe: Identity<T>,
) -> Result<Checked<T>, ProbeFault<T>> {
    ring.enter()
        .try_wait(None)
        .map_err(|error| Cause::Enter { probe, error })?;
    let mut queue = ring.completion();
    let head = queue.front().ok_or(Cause::Missing(probe))?;
    let parts = head.parts();
    if parts.token != T::probe(probe) {
        let observed = Observed::new(parts.token, parts.outcome, parts.flags);
        return Err(Cause::Unexpected { probe, observed });
    }
    let done = Checked::new(parts, probe).map_err(Cause::Check)?;
    head.commit();
    Ok(done)
}
