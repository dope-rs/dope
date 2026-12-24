use crate::{
    conn::{self, seat},
    io,
};
use dope::{queue, timer};
use std::ops;

/// the steps of a turn
pub trait Turns<'d, P: io::Protocol<'d>>: seat::Wires<'d, P> {
    /// input of this turn
    type Page: Default;
    type Land<'q>;
    type Said<'w>: Default
    where
        Self: 'w;

    /// whether nothing is left in either direction
    fn is_still(_: &Self::Own) -> bool {
        false
    }
    /// whether the message continues without its connection
    fn is_lost(_: &Self::Own) -> bool {
        false
    }
    /// unread input bytes
    fn kept(_: &Self::Own) -> usize {
        0
    }
    /// as many of them as stand in the way of the next receive
    fn held(_: &Self::Own, _: &conn::Ranks<'d>) -> usize {
        0
    }
    /// whether the message takes its input as it comes
    fn can_take(_: &Self::Own) -> bool {
        false
    }
    /// notes the step that the row takes when its turn in the line comes; `Break`: it stands there already
    fn owe(place: &mut seat::Place<'_, 'd, P, Self>, step: io::Step) -> ops::ControlFlow<()>;
    /// takes that step; `None`: a turn came before
    fn owed(place: &mut seat::Place<'_, 'd, P, Self>) -> Option<io::Step>;
    fn can_go(_: &seat::Place<'_, 'd, P, Self>, _: io::Step) -> bool {
        true
    }
    fn land<'q, K: conn::Kind<'d, Protocol = P>>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        wave: &mut Self::Wave,
        land: Self::Land<'_>,
        ending: bool,
        now: timer::Tick,
        slots: queue::Slots<'q, 'd, queue::Two>,
    ) -> Result<(seat::Landed, Self::Page, queue::Slots<'q, 'd, queue::Two>), seat::Stay>;
    fn hold(_: &mut seat::Place<'_, 'd, P, Self>, _: Self::Page, _: timer::Tick) {}
    fn run<'w, A: io::Pace>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        wave: &'w mut Self::Wave,
        page: Self::Page,
        site: seat::Site<'_, 'd, P>,
    ) -> (seat::Next<P::Error>, Self::Said<'w>)
    where
        Self: 'w;
    fn send<'q, C: queue::More>(
        place: &mut seat::Place<'_, 'd, P, Self>,
        said: Self::Said<'_>,
        step: io::Step,
        slots: queue::Slots<'q, 'd, C>,
    ) -> seat::Fly<queue::Slots<'q, 'd, C>, queue::Slots<'q, 'd, C::Less>>;
    /// drops the unread input
    fn drain(_: &mut seat::Place<'_, 'd, P, Self>) {}
    /// the wire failed and the message goes on
    fn lose(place: &mut seat::Place<'_, 'd, P, Self>);
}
