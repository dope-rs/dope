use std::pin;

use crate::conn::{id, stream::BoundEvent};
use crate::runtime::mux::handler::hook::set;
use crate::runtime::mux::{
    self,
    handler::{Handler, Slot},
};
use crate::stream;

type Observation<I> = <I as id::Temporal>::Observation;

pub type Event<'scope, 'd, H, const DOMAIN: u8, B, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        Slot<'scope, 'd, <H as Handler<'d, DOMAIN, B, I>>::Connection, DOMAIN, B>,
        id::Handle<I, DOMAIN>,
        BoundEvent<'scope>,
        Observation<I>,
    ),
    6,
>;

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    /// Retains the native event and payload for the application queue.
    const PULL: bool = false;

    fn stream<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>) -> mux::Disposition;

    fn early<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>) -> mux::Disposition {
        Self::stream(event)
    }
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn stream(_: Event<'_, 'd, H, DOMAIN, B, I>) -> mux::Disposition {
        mux::Disposition::Accept
    }
}
