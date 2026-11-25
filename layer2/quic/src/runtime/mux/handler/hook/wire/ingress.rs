use crate::runtime::mux::handler::hook::set;
use o3::buffer;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::net;
use crate::stream;

pub type Event<'scope, 'driver, H> =
    crate::runtime::mux::handler::hook::Event<(pin::Pin<&'scope mut H>, net::Ingress<'driver>), 1>;

pub trait Sink<const DOMAIN: u8, B, D, I, H = Self>: Sized
where
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn ingress<'scope, 'driver>(event: Event<'scope, 'driver, H>);
}

impl<const DOMAIN: u8, B, D, I, H> Sink<DOMAIN, B, D, I, H> for set::Off
where
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn ingress(_: Event<'_, '_, H>) {}
}
