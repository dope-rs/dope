use crate::runtime::mux::handler::hook::set;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::net;
use crate::stream;

pub type Event<'scope, H, const DOMAIN: u8, I> = crate::runtime::mux::handler::hook::Event<
    (pin::Pin<&'scope mut H>, net::Event<'scope, I, DOMAIN>),
    2,
>;

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn socket<'scope>(event: Event<'scope, H, DOMAIN, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn socket(_: Event<'_, H, DOMAIN, I>) {}
}
