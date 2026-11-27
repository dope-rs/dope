use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::Handler;
use crate::runtime::mux::handler::hook::set;
use crate::stream;

pub type Event<'scope, 'd, H, const DOMAIN: u8, B, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        &'scope mut <H as Handler<'d, DOMAIN, B, I>>::Connection,
        id::Handle<I, DOMAIN>,
    ),
    4,
>;

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn rejected<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn rejected(_: Event<'_, 'd, H, DOMAIN, B, I>) {}
}
