use crate::runtime::mux::handler::hook::set;
use o3::buffer;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::net;
use crate::stream;

pub type Event<'scope, H, const DOMAIN: u8, I> = crate::runtime::mux::handler::hook::Event<
    (pin::Pin<&'scope mut H>, net::Event<'scope, I, DOMAIN>),
    2,
>;

pub trait Sink<const DOMAIN: u8, B, D, I, H = Self>: Sized
where
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn socket<'scope>(event: Event<'scope, H, DOMAIN, I>);
}

impl<const DOMAIN: u8, B, D, I, H> Sink<DOMAIN, B, D, I, H> for set::Off
where
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn socket(_: Event<'_, H, DOMAIN, I>) {}
}
