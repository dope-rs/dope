use dope_sys::{
    io::reactor::complete::{self, flags::Flow},
    probe::{Cause, State, Stopped},
};
pub(crate) use listener::Listener;
pub use range::Range;
pub use released::Released;

use crate::{
    Observed, Ring,
    reactor::{
        cq,
        ring::{Checked, Phase, Probe, ProbeFault},
        sq,
    },
};

mod accepted;
pub(in crate::reactor::ring) use accepted::Accepted;
mod listener;
mod range;
pub(super) mod recovery;
mod released;

pub trait Owner {
    type Token;
    fn ring(&mut self) -> &mut Ring<Self::Token>;
}

impl<T> Owner for Ring<T> {
    type Token = T;
    fn ring(&mut self) -> &mut Ring<T> {
        self
    }
}

pub struct Waiting<S> {
    pub(super) state: S,
    pub(super) probe: Probe,
}

type Cancelled<T> = Result<(), Stopped<State<(), Probe>, ProbeFault<T>>>;
type Completion<S, T> = Result<(S, Checked<T>), Stopped<S, ProbeFault<T>>>;

pub(super) fn run<T: complete::Token>(
    ring: &mut Ring<T>,
    entry: &sq::Owned<T>,
    probe: Probe,
) -> Result<Checked<T>, ProbeFault<T>> {
    submit(ring, entry, probe)?;
    next(ring, probe)
}

pub(super) fn submit<T: complete::Token>(
    ring: &mut Ring<T>,
    entry: &sq::Owned<T>,
    probe: Probe,
) -> Result<(), ProbeFault<T>> {
    reserve(ring, probe)?.prepare(entry).push();
    Ok(())
}

fn cancel<T: complete::Token>(
    ring: &mut Ring<T>,
    probe: Probe,
) -> Result<Checked<T>, ProbeFault<T>> {
    use dope_sys::engine::admit::Service as _;

    let target = probe.token::<T>();
    let complete = probe.cancel::<T>();
    let Ok(()) = reserve(ring, probe)?.cancel::<false>(target, complete);
    next(ring, probe)
}

pub(super) fn cancel_active<T: complete::Token>(ring: &mut Ring<T>, probe: Probe) -> Cancelled<T> {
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

fn reserve<T: complete::Token>(
    ring: &mut Ring<T>,
    probe: Probe,
) -> Result<sq::Vacancy<'_, T>, ProbeFault<T>> {
    let mapped = &mut ring.mapped;
    match sq::Queue::new(&mut mapped.sq).try_take() {
        Ok(vacancy) => Ok(vacancy),
        Err(submit) => Err(Cause::Residual {
            probe,
            submit: submit.into(),
            complete: cq::Queue::<T>::new(&mut mapped.completion).available(),
        }),
    }
}

pub(super) fn acknowledge<T: complete::Token>(
    ring: &mut Ring<T>,
    probe: Probe,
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

pub(super) fn next<T: complete::Token>(
    ring: &mut Ring<T>,
    probe: Probe,
) -> Result<Checked<T>, ProbeFault<T>> {
    ring.enter()
        .try_wait(None)
        .map_err(|error| Cause::Enter { probe, error })?;
    let mut queue = ring.completion();
    let head = queue.front().ok_or(Cause::Missing(probe))?;
    let parts = head.parts();
    if parts.token != probe.token::<T>() {
        let observed = Observed::new(parts.token, parts.outcome, parts.flags);
        return Err(Cause::Unexpected { probe, observed });
    }
    let done = Checked::new(parts, probe).map_err(Cause::Check)?;
    head.commit();
    Ok(done)
}

impl<S: Owner<Token: complete::Token>> Waiting<S> {
    pub fn submit(
        mut state: S,
        entry: &sq::Owned<S::Token>,
        probe: Probe,
    ) -> Result<Self, Stopped<S, ProbeFault<S::Token>>> {
        if let Err(cause) = submit(state.ring(), entry, probe) {
            return Err(Stopped { state, cause });
        }
        Ok(Self { state, probe })
    }

    pub fn resume(
        stopped: Stopped<Self, ProbeFault<S::Token>>,
    ) -> Result<Self, Stopped<Self, ProbeFault<S::Token>>> {
        let Stopped { mut state, cause } = stopped;
        let unread = cause.unread();
        let result = match unread {
            Some(observed) => acknowledge(state.state.ring(), state.probe, observed),
            None => Ok(()),
        };
        Stopped::attach(state, result).map(|(state, ())| state)
    }

    pub fn finish(mut self) -> Completion<S, S::Token> {
        let result = next(self.state.ring(), self.probe);
        Stopped::attach(self.state, result)
    }

    pub fn next(mut self) -> Completion<Phase<S>, S::Token> {
        let result = next(self.state.ring(), self.probe);
        let (waiting, done) = Stopped::attach(self, result).map_err(Stopped::active)?;
        let state = match done.meta().flow() {
            Flow::Last => State::Idle(waiting.state),
            Flow::More => State::Active(waiting),
        };
        Ok((state, done))
    }
}
