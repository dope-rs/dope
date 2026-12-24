use crate::ask;
use dope::wake;
use dope_manifold::desk;

/// the desk and the places of a question
pub(crate) struct Here<'x, U: desk::Pool> {
    pub(crate) desk: &'x mut desk::Desk<'x, U>,
    pub(crate) places: &'x mut [ask::Place<'x, U>],
    pub(crate) wake: wake::Wake<'x>,
}

impl<'x, U: desk::Pool> Here<'x, U> {
    pub(crate) fn new(turn: &'x mut crate::Turn<'_>, to: ask::Handle<U>) -> Option<Self> {
        let (port, places) = turn.asks.find(to)?;
        let (pool, wake) = port.desk.reach(turn.key, turn.seen.wake());
        Some(Self {
            desk: pool,
            places,
            wake,
        })
    }
}
