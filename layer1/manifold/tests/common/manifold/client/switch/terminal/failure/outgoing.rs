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

    fn prepare<'a, 'd, ID: Identity + 'd, I: send::Source<'a>>(
        context: send::Context<'a, 'd, ID, Outgoing<LATE>, send::Storage<'a, Buffer<1>>>,
        plain: I,
        end: terminal::Send<'_, terminal::Error<'d, Outgoing<LATE>>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl send::raw::Payload<'a>>>
    where
        'd: 'a,
    {
        assert!(plain.is_empty(), "unexpected application output");
        let send = context.into_state();
        end.output(send.buffered())
    }

    fn after_send<'a, 'd, ID: Identity + 'd>(
        context: send::Context<
            'a,
            'd,
            ID,
            Outgoing<LATE>,
            send::Completion<'a, Self::Reclaim, Buffer<1>>,
        >,
        end: terminal::Send<'_, terminal::Error<'d, Outgoing<LATE>>>,
    ) -> terminal::Processed<send::Transition<'a, Self::Reclaim, impl send::raw::Payload<'a>>>
    where
        'd: 'a,
    {
        let (wire, done) = context.into_parts();
        assert!(LATE && wire.failed, "complete outgoing close output");
        let send = done.consume_max();
        let complete = send.bytes.is_empty();
        let output = send::Transition::unchanged(send.buffered());
        if complete {
            end.terminal(
                output,
                terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Completion)),
            )
        } else {
            end.output(output)
        }
    }

    fn settle<'a, 'd, ID: Identity + 'd>(
        context: send::Context<
            'a,
            'd,
            ID,
            Outgoing<LATE>,
            send::Completion<'a, Self::Reclaim, Buffer<1>>,
        >,
        _: Option<terminal::Drain<'_, 'd, Outgoing<LATE>>>,
    ) -> send::Transition<'a, Self::Reclaim, impl send::raw::Payload<'a>>
    where
        'd: 'a,
    {
        let (wire, done) = context.into_parts();
        assert!(wire.failed, "retire outgoing close output");
        send::Transition::unchanged(done.consume_max().buffered())
    }

    fn flush<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, Outgoing<LATE>, send::Storage<'a, Buffer<1>>>,
        end: terminal::Send<'_, terminal::Error<'d, Outgoing<LATE>>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl send::raw::Payload<'a>>>
    where
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        assert!(
            wire.failed || send.bytes.is_empty(),
            "only close output is buffered"
        );
        end.output(send.buffered())
    }

    fn drain<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, Outgoing<LATE>, send::Storage<'a, Buffer<1>>>,
        _: Option<terminal::Drain<'_, 'd, Outgoing<LATE>>>,
    ) -> send::Prepared<'a, Self::Reclaim, impl send::raw::Payload<'a>>
    where
        'd: 'a,
    {
        let (wire, send) = context.into_parts();
        assert!(wire.failed, "retire outgoing close output");
        send.buffered()
    }

    fn close<'a, 'd, ID: Identity + 'd>(
        context: send::Context<'a, 'd, ID, Outgoing<LATE>, send::Storage<'a, Buffer<1>>>,
        end: terminal::Send<'_, terminal::Error<'d, Outgoing<LATE>>>,
    ) -> terminal::Processed<send::Prepared<'a, Self::Reclaim, impl send::raw::Payload<'a>>>
    where
        'd: 'a,
    {
        let (wire, mut send) = context.into_parts();
        assert!(!wire.failed, "close wire once");
        wire.failed = true;
        if LATE {
            send.bytes = (*b"!").into();
            end.output(send.buffered())
        } else {
            end.terminal(
                send.buffered(),
                terminal::Terminal::Failed(terminal::Error::from_cause(Cause::Close)),
            )
        }
    }
}
