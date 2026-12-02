use dope_core::driver::route;
pub mod domain;
pub mod failure;
pub mod open;
pub mod receive;
pub mod send;
pub mod terminal;

/// A protocol and route-storage family owned by its enclosing assembly.
/// Borrowed wire state retains its storage owner independently of the driver brand.
pub trait Spec: Sized {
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
    type SendStorage<'d>: send::Store + 'd
    where
        Self: 'd;
    /// Selector that structurally determines the exact open-error family.
    type OpenFailure: failure::Class<Self, failure::Open>;
    /// Selector that structurally determines the exact terminal-error family.
    type TerminalFailure: failure::Class<Self, failure::Terminal>;

    type Bootstrap;
    type Receive: receive::Policy<Self>;
    type Reclaim: send::reclaim::Policy;

    fn has_send_capacity<'w, 'd: 'w, ID: route::Identity + 'w>(
        _: &Self::Runtime<'w, 'd, ID>,
    ) -> bool
    where
        Self: 'w,
    {
        true
    }

    fn encode<'input, 'w, ID: route::Identity + 'w, I: send::Source<'input>>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: &mut send::progress::Input<'input, I>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        std::task::Poll::Ready(Ok(()))
    }

    fn after_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: dope_core::io::transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        (Ok(()), send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: dope_core::io::transfer::Len,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (std::task::Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        (std::task::Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        std::task::Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
        _: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> std::task::Poll<()>
    where
        Self: 'w,
    {
        std::task::Poll::Ready(())
    }

    fn close_send<'w, ID: route::Identity + 'w>(
        _: &mut Self::Connection<'w, ID>,
        _: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        std::task::Poll::Ready(Ok(()))
    }

    /// Borrows the selected application protocol after negotiation completes.
    /// Wires without protocol negotiation return `Ready(None)`.
    fn negotiated_protocol<'a, 'w, ID: route::Identity + 'w>(
        _: &'a Self::Connection<'w, ID>,
    ) -> std::task::Poll<Option<&'a [u8]>>
    where
        Self: 'w,
    {
        std::task::Poll::Ready(None)
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Identity;

impl Spec for Identity {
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
    type Receive = receive::Transparent;
    type Reclaim = send::reclaim::OnComplete;
}

impl<'w, 'd: 'w, ID: route::Identity + 'w> open::Runtime<'w, 'd, Identity, ID> for Identity {
    fn try_open(&mut self) -> Result<Option<(Identity, ())>, open::Error<'w, Identity>> {
        Ok(Some((Identity, ())))
    }
}
