use o3::buffer;
use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::hook::set;
use crate::runtime::mux::handler::{Handler, Slot};
use crate::stream;

type Observation<I> = <I as id::Temporal>::Observation;

pub type Event<'scope, H, const DOMAIN: u8, B, D, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        Slot<'scope, <H as Handler<DOMAIN, B, D, I>>::Connection, DOMAIN, B, D>,
        id::Handle<I, DOMAIN>,
        B,
        Observation<I>,
    ),
    7,
>;

pub trait Sink<const DOMAIN: u8, B, D, I, H = Self>: Sized
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    /// Retains native datagrams for explicit application-queue consumption.
    const PULL: bool = false;

    fn datagram<'scope>(event: Event<'scope, H, DOMAIN, B, D, I>);
}

impl<const DOMAIN: u8, B, D, I, H> Sink<DOMAIN, B, D, I, H> for set::Off
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn datagram(_: Event<'_, H, DOMAIN, B, D, I>) {}
}
