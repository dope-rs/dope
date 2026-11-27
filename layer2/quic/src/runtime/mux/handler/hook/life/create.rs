use std::pin;

use crate::conn::{id, scope};
use crate::runtime::mux::handler;
use crate::stream;

/// Initializes unit connection state without emitting a creation event.
pub struct Unit;

/// Routes connection initialization to a creation sink.
pub struct Call;

/// Application-owned decision made before a transport slot is installed.
pub enum Decision<C> {
    Install(C),
    Reject,
}

pub type Event<'scope, 'd, H, const DOMAIN: u8, B, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        scope::Access<'scope, 'd, DOMAIN, B, true>,
        id::Handle<I, DOMAIN>,
    ),
    3,
>;

pub trait Mode<'d, H, const DOMAIN: u8, B, I>
where
    H: handler::Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn create(event: Event<'_, 'd, H, DOMAIN, B, I>) -> Decision<H::Connection>;
}

impl<'d, H, const DOMAIN: u8, B, I> Mode<'d, H, DOMAIN, B, I> for Unit
where
    H: handler::Handler<'d, DOMAIN, B, I, Connection = ()>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn create(event: Event<'_, 'd, H, DOMAIN, B, I>) -> Decision<H::Connection> {
        let Event { .. } = event;
        Decision::Install(())
    }
}

impl<'d, H, const DOMAIN: u8, B, I> Mode<'d, H, DOMAIN, B, I> for Call
where
    H: Sink<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn create(event: Event<'_, 'd, H, DOMAIN, B, I>) -> Decision<H::Connection> {
        Decision::Install(H::create(event))
    }
}

pub trait Sink<'d, const DOMAIN: u8, B, I>:
    handler::Handler<'d, DOMAIN, B, I, Create = Call>
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn create(event: Event<'_, 'd, Self, DOMAIN, B, I>) -> Self::Connection;
}
