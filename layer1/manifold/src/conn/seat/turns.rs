use crate::{
    conn::{self, life, seat},
    io,
};
use dope::{queue, timer};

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
    /// queues `step` after the row's last answer, which may be of an earlier pass
    fn follow(
        _: &mut seat::Place<'_, 'd, P, Self>,
        _: io::Step,
        (_word, _now): (life::Spoke, life::Spoke),
    ) {
    }
    /// queues the row first: its last answer is already out
    fn again(_: &mut seat::Place<'_, 'd, P, Self>, _: life::Spoke) {}
    fn can_go(_: &seat::Place<'_, 'd, P, Self>, _: io::Step) -> bool {
        true
    }
    fn gone(_: &mut seat::Place<'_, 'd, P, Self>) -> Option<io::Step> {
        None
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
    fn drain(_: &mut Self::Own) {}
    /// the wire failed and the message goes on
    fn lose(place: &mut seat::Place<'_, 'd, P, Self>);
}
