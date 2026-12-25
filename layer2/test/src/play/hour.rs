use dope_sys::ring;

/// nanoseconds on the clock of a played kernel, which no other program holds up
pub(super) struct Hour(pub(super) u64);

impl Default for Hour {
    fn default() -> Self {
        Self(Self::START)
    }
}

impl Hour {
    /// later than any machine has been up
    pub(super) const START: u64 = {
        use crate::Clock;
        Clock::tick(0).ns()
    };
    /// what an enter takes
    const STEP: u64 = 10_000;

    /// an enter that brought something is over
    pub(super) const fn step(&mut self) {
        self.0 += Self::STEP;
    }

    /// nothing came before the moment for which the worker waits, so that is now
    pub(super) fn wait(&mut self, until: ring::raw::Until) {
        self.step();
        if let ring::raw::Until::At(due) = until {
            self.0 = self.0.max(due.nanos());
        }
    }
}
