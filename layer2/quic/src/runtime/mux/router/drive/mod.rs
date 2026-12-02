#[derive(Clone, Copy, Eq, PartialEq, dope::WorkGraph)]
#[repr(u8)]
pub(super) enum Phase {
    Notify,
    Deadline,
    Reap,
    Flush,
}

#[derive(Default)]
pub(in crate::runtime) struct State {
    pub(super) phase: PhaseGraph,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Step {
    Driven,
    Idle,
}

impl Step {
    pub(in crate::runtime::mux) const fn is_driven(self) -> bool {
        matches!(self, Self::Driven)
    }
}
