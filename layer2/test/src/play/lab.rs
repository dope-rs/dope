use crate::play;
use dope::timer;
use dope_manifold::{chore, worker};
use dope_sys::ring;

/// a worker on the played kernel, turned by hand
pub struct Lab<'r, 'd, T: worker::Kinds<'d, worker::Zero>, K: ring::raw::Kernel = play::Engine> {
    pub work: worker::Worker<'r, 'd, T, K>,
    pub net: play::Net,
    pub now: timer::Tick,
}

impl<'d, T, K> Lab<'_, 'd, T, K>
where
    T: worker::Kinds<'d, worker::Zero, Host: worker::Host>,
    K: ring::raw::Kernel,
{
    pub fn time(&mut self, ms: u64) {
        use crate::Clock;
        self.now = Clock::tick(ms);
    }

    /// submits requests and collects completions
    pub fn enter(&mut self) {
        use dope::timer::Due;
        self.work.ring.enter(self.now, Due::PAST);
    }

    /// runs one pass, returns how long the worker would sleep
    pub fn pass(&mut self) -> timer::Span {
        use dope_manifold::chore::Idle;
        let mut idle = Idle::NEW;
        self.step(&mut idle)
    }

    /// a pass with a front
    pub fn step(&mut self, front: &mut impl chore::Front<'d, Host = T::Host>) -> timer::Span {
        if self.net.is_told() {
            self.enter();
        }
        let step = self.work.step(self.now, front).expect("a worker at work");
        self.enter();
        let due = step.continue_value().expect("a front that goes on");
        due.rest(self.now)
    }

    /// runs passes until the worker is idle, returns how long it would sleep
    #[track_caller]
    pub fn calm(&mut self) -> timer::Span {
        let mut passes = 0..1000;
        loop {
            passes.next().expect("a worker that rests");
            let rest = self.pass();
            if self.is_quiet() && rest != timer::Span::ZERO {
                return rest;
            }
        }
    }

    /// whether every completion has been read
    pub fn is_quiet(&mut self) -> bool {
        use dope::queue::Zero;
        let mut batch = self.work.ring.batch::<Zero>();
        batch.front().is_none() && batch.handed().is_some() && !self.net.is_told()
    }
}
