use crate::runtime::mux::handler::hook::set;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::{Close, Handler};
use crate::stream;

pub type Event<'scope, 'd, H, const DOMAIN: u8, B, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        Close<'scope>,
        <H as Handler<'d, DOMAIN, B, I>>::Connection,
        id::Handle<I, DOMAIN>,
    ),
    5,
>;

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn close<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn close(_: Event<'_, 'd, H, DOMAIN, B, I>) {}
}
