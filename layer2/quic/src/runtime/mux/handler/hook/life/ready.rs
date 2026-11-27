use std::pin;

use crate::conn::id;
use crate::runtime::mux::handler::hook::set;
use crate::runtime::mux::handler::{Handler, Slot};
use crate::runtime::routing::registry::Notification;
use crate::stream;

type Observation<I> = <I as id::Temporal>::Observation;

pub struct Event<'scope, 'd, H, const DOMAIN: u8, B, I>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    handler: pin::Pin<&'scope mut H>,
    slot: Slot<'scope, 'd, H::Connection, DOMAIN, B>,
    handle: id::Handle<I, DOMAIN>,
    at: Observation<I>,
    notified: &'scope mut Notification,
}

impl<'scope, 'd, H, const DOMAIN: u8, B, I> Event<'scope, 'd, H, DOMAIN, B, I>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    pub(in crate::runtime) fn new(
        handler: pin::Pin<&'scope mut H>,
        slot: Slot<'scope, 'd, H::Connection, DOMAIN, B>,
        handle: id::Handle<I, DOMAIN>,
        at: Observation<I>,
        notified: &'scope mut Notification,
    ) -> Self {
        Self {
            handler,
            slot,
            handle,
            at,
            notified,
        }
    }

    /// The client retains this notification until its bounded callback drain.
    pub(crate) fn defer(&mut self) {
        *self.notified = Notification::Pending;
    }
}

impl<'scope, 'd, H, const DOMAIN: u8, B, I> From<Event<'scope, 'd, H, DOMAIN, B, I>>
    for (
        pin::Pin<&'scope mut H>,
        Slot<'scope, 'd, H::Connection, DOMAIN, B>,
        id::Handle<I, DOMAIN>,
        Observation<I>,
    )
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn from(value: Event<'scope, 'd, H, DOMAIN, B, I>) -> Self {
        (value.handler, value.slot, value.handle, value.at)
    }
}

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn established<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn established(_: Event<'_, 'd, H, DOMAIN, B, I>) {}
}
