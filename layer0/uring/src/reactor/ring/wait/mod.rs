use dope_sys::{
    io::reactor::complete::flags::Flow,
    probe::{Cause, State, Stopped},
    table::token,
};
pub(crate) use listener::Listener;
pub use range::Range;
pub use released::Released;

use crate::{
    Observed, Ring,
    reactor::{
        cq,
        ring::{Checked, Identity, Interrupted, Phase, ProbeFault},
        sq,
    },
};

mod accepted;
pub(in crate::reactor::ring) use accepted::Accepted;
mod listener;
mod range;
pub(super) mod recovery;
mod released;

pub trait Owner<T> {
    fn ring(&mut self) -> &mut Ring<T>;
}

impl<T> Owner<T> for Ring<T> {
    fn ring(&mut self) -> &mut Ring<T> {
        self
    }
}

pub struct Waiting<S, T: token::Codec> {
    pub(super) state: S,
    pub(super) probe: Identity<T>,
}

type Cancelled<T> = Result<(), Stopped<State<(), Identity<T>>, ProbeFault<T>>>;
type Completion<S, T> = Result<(Phase<S, T>, Checked<T>), Interrupted<S, T>>;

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
    reserve(ring, probe)?.prepare(entry).push();
    Ok(())
}

fn cancel<T: token::Codec>(
    ring: &mut Ring<T>,
    probe: Identity<T>,
) -> Result<Checked<T>, ProbeFault<T>> {
    let target = T::probe(probe);
    let complete = T::cancel_probe(probe);
    reserve(ring, probe)?.cancel::<false>(target, complete);
    next(ring, probe)
}

pub(super) fn cancel_active<T: token::Codec>(
    ring: &mut Ring<T>,
    probe: Identity<T>,
) -> Cancelled<T> {
    let done = cancel(ring, probe).map_err(|cause| Stopped {
        state: State::Active(probe),
        cause,
    })?;
    match done.meta().flow() {
        Flow::Last => done.cancel().map_err(|cause| Stopped {
            state: State::Idle(()),
            cause: Cause::Check(cause),
        }),
        Flow::More => Err(Stopped {
            state: State::Active(probe),
            cause: Cause::Check(done.nonterminal()),
        }),
    }
}

fn reserve<T: token::Codec>(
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

impl<S: Owner<T>, T: token::Codec> Waiting<S, T> {
    pub fn submit(
        mut state: S,
        entry: &sq::Owned<T>,
        probe: Identity<T>,
    ) -> Result<Self, Stopped<S, ProbeFault<T>>> {
        if let Err(cause) = submit(state.ring(), entry, probe) {
            return Err(Stopped { state, cause });
        }
        Ok(Self { state, probe })
    }

    pub fn resume(
        stopped: Stopped<Self, ProbeFault<T>>,
        mut report: impl FnMut(ProbeFault<T>),
    ) -> Result<Self, Stopped<Self, ProbeFault<T>>> {
        let Stopped { mut state, cause } = stopped;
        let unread = cause.unread();
        report(cause);
        let result = match unread {
            Some(observed) => acknowledge(state.state.ring(), state.probe, observed),
            None => Ok(()),
        };
        Stopped::attach(state, result).map(|(state, ())| state)
    }

    pub fn finish(mut self) -> Result<(S, Checked<T>), Stopped<S, ProbeFault<T>>> {
        let result = next(self.state.ring(), self.probe);
        Stopped::attach(self.state, result)
    }

    pub fn next(mut self) -> Completion<S, T> {
        let result = next(self.state.ring(), self.probe);
        let (waiting, done) = Stopped::attach(self, result).map_err(Stopped::active)?;
        let state = match done.meta().flow() {
            Flow::Last => State::Idle(waiting.state),
            Flow::More => State::Active(waiting),
        };
        Ok((state, done))
    }
}
