use dope_core::driver::route::Identity;
use crate::network::wire::{self, send, terminal};
use send::reclaim;

pub struct Direct;

impl<W: wire::Spec<Send = Self>> send::Policy<W> for Direct {
    type Reclaim = reclaim::OnComplete;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, input: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> send::Handoff<Self::Reclaim> where W: 'w {
        ready.submit_input::<_, false>(input)
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, _: send::Sent,
        _: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> (send::Progress, send::Availability) where W: 'w {
        (ready.idle::<false>(), send::Availability::Unchanged)
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, _: send::Sent,
        _: Option<terminal::Drain<'_, 'w, W>>,
    ) -> (send::Progress, send::Availability) where W: 'w {
        let progress = if ready.is_discarded() { send::Progress::Discarded } else { ready.idle::<true>() };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> send::Progress where W: 'w { ready.idle::<false>() }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Ready<'a, 'w, 'd, ID, W>, _: Option<terminal::Drain<'_, 'w, W>>,
    ) -> send::Progress where W: 'w { ready.idle::<true>() }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        ready: send::Seal<'a, 'w, 'd, ID, W>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, W>>,
    ) -> send::Progress where W: 'w { ready.idle::<false>() }
}
