use crate::network::wire::receive::Transparent;
use crate::network::wire::send::{progress, reclaim};
use dope_core::driver::receive::Target;
use dope_core::driver::route;
use std::task::Poll;
pub mod domain;
pub mod failure;
pub mod open;
pub mod receive;
pub mod send;
pub mod terminal;

/// A protocol and route-storage family owned by its enclosing assembly.
/// Borrowed wire state retains its storage owner independently of the driver brand.
pub trait Spec: Sized {
    const IDENTITY: Option<send::Identity<Self>> = None;

    /// Whether wire send operations can wait for shared send capacity.
    const SEND_CAN_WAIT: bool = true;

    type Connection<'d, ID: route::Identity + 'd>: 'd
    where
        Self: 'd;
    type Storage<ID: route::Identity>;
    type Binding<'d, ID: route::Identity + 'd>: 'd
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: route::Identity + 'w>: open::Runtime<'w, 'd, Self, ID> + 'w
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>: reclaim::Proof + 'd
    where
        Self: 'd;
    /// Selector that structurally determines the exact open-error family.
    type OpenFailure: failure::Class<Self, failure::Open>;
    /// Selector that structurally determines the exact terminal-error family.
    type TerminalFailure: failure::Class<Self, failure::Terminal>;

    type Bootstrap;
    type Receive: receive::Policy<Self>;

    fn has_capacity<'w, 'd: 'w, ID: route::Identity + 'w>(_: &Self::Runtime<'w, 'd, ID>) -> bool
    where
        Self: 'w,
    {
        true
    }

    fn encode<'input, 'w, ID: route::Identity + 'w, I: send::Source<'input>>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        Poll::Ready(Ok(()))
    }

    fn after_send<'a, 'turn, 'w, 'd, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        done: send::Complete<'a, Self::SendStorage<'w>>,
        _: terminal::Send<'turn, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> (
        Option<terminal::Failed<'turn>>,
        send::Availability,
        Option<send::raw::Output<'a, Self::SendStorage<'w>>>,
    )
    where
        Self: 'w,
    {
        (
            None,
            send::Availability::Unchanged,
            send::raw::Output::complete(done),
        )
    }

    fn settle_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        (Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        Poll::Ready(())
    }

    fn close_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        Poll::Ready(Ok(()))
    }

    /// Borrows the selected application protocol after negotiation completes.
    /// Wires without protocol negotiation return `Ready(None)`.
    fn protocol<'a, 'w, ID: route::Identity + 'w>(
        _: &'a Self::Connection<'w, ID>,
    ) -> Poll<Option<&'a [u8]>>
    where
        Self: 'w,
    {
        Poll::Ready(None)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Identity;

impl Spec for Identity {
    const IDENTITY: Option<send::Identity<Self>> = Some(send::Identity::PLAIN);
    const SEND_CAN_WAIT: bool = false;

    type Connection<'d, ID: route::Identity + 'd>
        = Self
    where
        Self: 'd;
    type Storage<ID: route::Identity> = Self;
    type Binding<'d, ID: route::Identity + 'd>
        = Self
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: route::Identity + 'w>
        = Self
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = ()
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;

    type Bootstrap = Identity;
    type Receive = Transparent;
}

impl<'w, 'd: 'w, ID: route::Identity + 'w> open::Runtime<'w, 'd, Identity, ID> for Identity {
    fn try_open(&mut self) -> Result<Option<(Identity, ())>, open::Error<'w, Identity>> {
        Ok(Some((Identity, ())))
    }
}
