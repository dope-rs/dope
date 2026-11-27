use crate::executor;

mod run;

pub(crate) use run::run;

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Outcome {
    Quiesced,
    Forced,
}

#[must_use]
pub struct Report<Q> {
    request: executor::Requested<Q>,
    outcome: Outcome,
}

impl<Q> Report<Q> {
    pub(crate) const fn new(request: executor::Requested<Q>, outcome: Outcome) -> Self {
        Self { request, outcome }
    }

    pub const fn outcome(&self) -> Outcome {
        self.outcome
    }

    pub fn into_parts(self) -> (executor::Requested<Q>, Outcome) {
        (self.request, self.outcome)
    }
}
