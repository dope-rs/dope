use crate::client::{attempt::mode, side};

pub(in crate::client::conn::engine) trait Sequence {
    const COUNT: u8;
}

impl<X> Sequence for (mode::Local, X) {
    const COUNT: u8 = 5;
}

impl Sequence for (mode::Service, side::Disabled) {
    const COUNT: u8 = 4;
}

impl<R> Sequence for (mode::Service, side::Enabled<R>) {
    const COUNT: u8 = 5;
}

pub(super) enum Step {
    Dirty,
    Cancellations,
    Submission,
    Liveness,
    Credit,
}

impl Step {
    pub(super) fn take<P: Sequence>(next: &mut u8) -> Self {
        let current = *next;
        *next = if current + 1 == P::COUNT {
            0
        } else {
            current + 1
        };
        match current {
            0 => Self::Dirty,
            1 if P::COUNT == 5 => Self::Cancellations,
            index if index == P::COUNT - 3 => Self::Submission,
            index if index == P::COUNT - 2 => Self::Liveness,
            _ => Self::Credit,
        }
    }
}
