use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::hook::set;
use crate::runtime::mux::handler::{Handler, Slot};
use crate::stream;

type Observation<I> = <I as id::Temporal>::Observation;

pub type Event<'scope, 'd, H, const DOMAIN: u8, B, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        Slot<'scope, 'd, <H as Handler<'d, DOMAIN, B, I>>::Connection, DOMAIN, B>,
        id::Handle<I, DOMAIN>,
        B,
        Observation<I>,
    ),
    7,
>;

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    /// Retains native datagrams for explicit application-queue consumption.
    const PULL: bool = false;

    fn datagram<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn datagram(_: Event<'_, 'd, H, DOMAIN, B, I>) {}
}
