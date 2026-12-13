use std::cell::Cell;

use dope_core::{driver::schedule::app::Work, io::event::Kind};

mod sealed;

pub use sealed::observed::Observed;

pub trait Direct<'d> {
    type Mark;

    fn select(&self, event: &Kind<'d>, work: Work<'_, 'd>) -> Self::Mark;

    fn applied(&self, mark: Self::Mark, deferred: bool);

    fn submitted(&self) -> Option<&Cell<bool>> {
        None
    }
}

pub enum Action<T> {
    Forward(T),
    Hold,
    Consume,
}

pub enum Phase {
    Park,
    Progress,
    Stop,
}

pub trait Probe<'d> {
    type Mark;

    fn select(&self, event: &Kind<'d>, occupied: bool) -> Action<Self::Mark>;

    fn applied(&self, mark: Self::Mark);

    fn is_ready(&self, phase: Phase) -> bool;

    fn replayed<T>(&self, refused: Option<T>) -> Option<T>;
}
