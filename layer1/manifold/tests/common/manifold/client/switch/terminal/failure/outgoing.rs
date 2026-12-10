use dope_core::driver::receive::Target;
use {
    crate::common::{Buffer, manifold::client::switch::terminal::failure::Cause},
    dope_core::driver::route::Identity,
    dope_manifold::network::wire::{
        self, failure, open,
        receive::{self, mode::Disabled},
        send::{self, progress},
        terminal,
    },
    std::task::Poll,
};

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

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        assert!(input.is_empty(), "unexpected application output");
        Poll::Ready(Ok(()))
    }

    fn after_send<'a, 'turn, 'w, 'd, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        done: send::Complete<'a, Self::SendStorage<'w>>,
        end: terminal::Send<'turn, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> (
        Option<terminal::Failed<'turn>>,
        send::Availability,
        Option<send::raw::Output<'a, Self::SendStorage<'w>>>,
    )
    where
        Self: 'w,
    {
        use send::Store as _;
        let store = Buffer::consume(done);
        assert!(LATE && wire.failed, "complete outgoing close output");
        let failed = if store.bytes.is_empty() {
            store.bytes = (*b"?").into();
            Some(end.fail(Cause::Completion))
        } else {
            None
        };
        (
            failed,
            send::Availability::Unchanged,
            // SAFETY: this projects the full output of the store from the completion.
            store
                .view()
                .nonempty()
                .map(|view| unsafe { send::raw::Output::new(view) }),
        )
    }

    fn settle_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        assert!(wire.failed, "retire outgoing close output");
        (Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        assert!(
            wire.failed || store.bytes.is_empty(),
            "only close output is buffered"
        );
        Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        assert!(wire.failed, "retire outgoing close output");
        Poll::Ready(())
    }

    fn close_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        assert!(!wire.failed, "close wire once");
        wire.failed = true;
        if LATE {
            store.bytes = (*b"!").into();
            Poll::Ready(Ok(()))
        } else {
            Poll::Ready(Err(terminal::Error::from_cause(Cause::Close)))
        }
    }
}
