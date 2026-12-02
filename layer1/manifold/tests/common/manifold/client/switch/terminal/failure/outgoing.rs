use dope_core::driver::route::Identity;
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_manifold::network::wire::send::reclaim;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};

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
    type Reclaim = reclaim::OnSubmit;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        input: &mut send::progress::Input<'input, I>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        assert!(input.is_empty(), "unexpected application output");
        std::task::Poll::Ready(Ok(()))
    }

    fn after_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        assert!(LATE && wire.failed, "complete outgoing close output");
        send::Consume::consume_max(store, sent);
        let result = if store.bytes.is_empty() {
            Err(terminal::Error::from_cause(Cause::Completion))
        } else {
            Ok(())
        };
        (result, send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (std::task::Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        assert!(wire.failed, "retire outgoing close output");
        send::Consume::consume_max(store, sent);
        (std::task::Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        assert!(
            wire.failed || store.bytes.is_empty(),
            "only close output is buffered"
        );
        std::task::Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> std::task::Poll<()>
    where
        Self: 'w,
    {
        assert!(wire.failed, "retire outgoing close output");
        std::task::Poll::Ready(())
    }

    fn close_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        assert!(!wire.failed, "close wire once");
        wire.failed = true;
        if LATE {
            store.bytes = (*b"!").into();
            std::task::Poll::Ready(Ok(()))
        } else {
            std::task::Poll::Ready(Err(terminal::Error::from_cause(Cause::Close)))
        }
    }
}
