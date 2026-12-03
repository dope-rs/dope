use crate::executor::task::storage::fixed::schedule;

#[must_use = "a selection must be handled before the application turn ends"]
pub enum Selection<'plane, 'turn, 'd, F, T: Copy, Source: 'plane = T> {
    Idle,
    Yielded,
    Ready(schedule::raw::Item<'plane, 'turn, 'd, F, T, Source>),
}
