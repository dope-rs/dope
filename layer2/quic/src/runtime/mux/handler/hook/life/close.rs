use crate::runtime::mux::handler::hook::set;
use o3::buffer;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::{Close, Handler};
use crate::stream;

pub type Event<'scope, H, const DOMAIN: u8, B, D, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        Close<'scope>,
        <H as Handler<DOMAIN, B, D, I>>::Connection,
        id::Handle<I, DOMAIN>,
    ),
    5,
>;

pub trait Sink<const DOMAIN: u8, B, D, I, H = Self>: Sized
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn close<'scope>(event: Event<'scope, H, DOMAIN, B, D, I>);
}

impl<const DOMAIN: u8, B, D, I, H> Sink<DOMAIN, B, D, I, H> for set::Off
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn close(_: Event<'_, H, DOMAIN, B, D, I>) {}
}
