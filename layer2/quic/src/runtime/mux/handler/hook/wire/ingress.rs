use crate::runtime::mux::handler::hook::set;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::net;
use crate::stream;

pub type Event<'scope, 'driver, H> =
    crate::runtime::mux::handler::hook::Event<(pin::Pin<&'scope mut H>, net::Ingress<'driver>), 1>;

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn ingress<'scope, 'driver>(event: Event<'scope, 'driver, H>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn ingress(_: Event<'_, '_, H>) {}
}
