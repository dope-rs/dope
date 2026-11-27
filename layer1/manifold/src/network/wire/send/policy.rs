use dope_core::driver::route::Identity;
use crate::network::wire::{self, send, terminal};

pub trait Policy<W: wire::Spec> {
    type Reclaim: send::reclaim::Policy;

    fn has_capacity<'w, 'd: 'w, ID: Identity + 'w>(_: &W::Runtime<'w, 'd, ID>) -> bool
    where W: 'w,
    { true }

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, input: I,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> send::Handoff<Self::Reclaim>
    where W: 'w;

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, sent: send::Sent,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> (send::Progress, send::Availability)
    where W: 'w;

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, sent: send::Sent,
        end: Option<terminal::Drain<'_, 'w, W>>,
    ) -> (send::Progress, send::Availability)
    where W: 'w;

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> send::Progress
    where W: 'w;

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>,
        end: Option<terminal::Drain<'_, 'w, W>>,
    ) -> send::Progress
    where W: 'w;

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, W>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> send::Progress
    where W: 'w;
}
