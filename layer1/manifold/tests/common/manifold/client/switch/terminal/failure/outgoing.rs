use dope_core::driver::route::Identity;
use dope_manifold::network::wire;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_manifold::network::wire::send::reclaim;

use crate::common::{Buffer, manifold::client::switch::terminal::failure::Cause};

pub struct State {
    failed: bool,
}

#[derive(Default)]
pub struct Outgoing<const LATE: bool>;

impl<const LATE: bool> failure::Errors<failure::Terminal> for Outgoing<LATE> {
    type Error<'d> = Cause;
}

impl<'w, 'd: 'w, ID: Identity + 'w, const LATE: bool> open::Runtime<'w, 'd, Outgoing<LATE>, ID>
    for Outgoing<LATE>
{
    fn try_open(&mut self) -> Result<Option<(State, Buffer<1>)>, open::Error<'w, Self>> {
        Ok(Some((State { failed: false }, Buffer::default())))
    }
}

impl<const LATE: bool> wire::Spec for Outgoing<LATE> {
    type Connection<'d, ID: Identity + 'd> = State;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd> = ();
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Self
    where
        'd: 'w;
    type SendStorage<'d> = Buffer<1>;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = receive::Transparent<Disabled>;
    type Send = Egress;
}

pub struct Egress;

impl<const LATE: bool> send::Policy<Outgoing<LATE>> for Egress {
    type Reclaim = reclaim::OnSubmit;

    fn send<'input, 'a, 'w: 'a, 'd: 'w + 'input, ID: Identity + 'w, I: send::Source<'input>>(
        ready: send::Ready<'a, 'w, 'd, ID, Outgoing<LATE>>,
        plain: I,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Outgoing<LATE>>>,
    ) -> send::Handoff<Self::Reclaim>
    where
        Outgoing<LATE>: 'w,
    {
        assert!(plain.is_empty(), "unexpected application output");
        ready.submit_transformed::<_, false>(send::progress::Input::new(plain))
    }

    fn after_send<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Outgoing<LATE>>,
        sent: send::Sent,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Outgoing<LATE>>>,
    ) -> (send::Progress, send::Availability)
    where
        Outgoing<LATE>: 'w,
    {
        assert!(
            LATE && ready.parts().0.failed,
            "complete outgoing close output"
        );
        ready.completed(sent);
        if ready.parts().1.bytes.is_empty() {
            end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
                Cause::Completion,
            )));
            (
                ready.submit_buffered::<true>(),
                send::Availability::Unchanged,
            )
        } else {
            (
                ready.submit_buffered::<false>(),
                send::Availability::Unchanged,
            )
        }
    }

    fn settle<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Outgoing<LATE>>,
        sent: send::Sent,
        _: Option<terminal::Drain<'_, 'w, Outgoing<LATE>>>,
    ) -> (send::Progress, send::Availability)
    where
        Outgoing<LATE>: 'w,
    {
        assert!(ready.parts().0.failed, "retire outgoing close output");
        ready.completed(sent);
        let progress = if ready.is_discarded() {
            send::Progress::Discarded
        } else {
            ready.submit_buffered::<true>()
        };
        (progress, send::Availability::Unchanged)
    }

    fn flush<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Outgoing<LATE>>,
        _: terminal::Send<'_, 'd, terminal::Error<'w, Outgoing<LATE>>>,
    ) -> send::Progress
    where
        Outgoing<LATE>: 'w,
    {
        let (wire, store) = ready.parts();
        assert!(
            wire.failed || store.bytes.is_empty(),
            "only close output is buffered"
        );
        ready.submit_buffered::<false>()
    }

    fn drain<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Ready<'a, 'w, 'd, ID, Outgoing<LATE>>,
        _: Option<terminal::Drain<'_, 'w, Outgoing<LATE>>>,
    ) -> send::Progress
    where
        Outgoing<LATE>: 'w,
    {
        assert!(ready.parts().0.failed, "retire outgoing close output");
        ready.submit_buffered::<true>()
    }

    fn close<'a, 'w: 'a, 'd: 'w, ID: Identity + 'w>(
        mut ready: send::Seal<'a, 'w, 'd, ID, Outgoing<LATE>>,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Outgoing<LATE>>>,
    ) -> send::Progress
    where
        Outgoing<LATE>: 'w,
    {
        let (wire, store) = ready.parts();
        assert!(!wire.failed, "close wire once");
        wire.failed = true;
        if LATE {
            store.bytes = (*b"!").into();
            ready.submit_buffered::<false>()
        } else {
            end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
                Cause::Close,
            )));
            ready.submit_buffered::<true>()
        }
    }
}
