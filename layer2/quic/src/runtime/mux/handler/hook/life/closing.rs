use crate::runtime::mux::handler::hook::set;
use o3::buffer;
use std::pin;

use crate::conn::{id, life, scope};
use crate::runtime::mux::handler;
use crate::runtime::mux::handler::hook::{
    data::release::Mode as _,
    set::{Dispatch, Select},
};
use crate::stream;
use handler::{Handler, Slot};

pub struct Event<'scope, H, const DOMAIN: u8, B, D, I>
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    handler: pin::Pin<&'scope mut H>,
    slot: Slot<'scope, H::Connection, DOMAIN, B, D>,
    handle: id::Handle<I, DOMAIN>,
}

impl<'scope, H, const DOMAIN: u8, B, D, I> Event<'scope, H, DOMAIN, B, D, I>
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    /// Moves reconnect ownership while terminal packet protection stays retained.
    pub fn into_saved(mut self) -> (Self, Option<life::Reconnect>) {
        let saved = self.slot.transport().security().take_final();
        (self, saved)
    }
}

impl<'scope, H, const DOMAIN: u8, B, D, I> From<Event<'scope, H, DOMAIN, B, D, I>>
    for (
        pin::Pin<&'scope mut H>,
        Slot<'scope, H::Connection, DOMAIN, B, D>,
        id::Handle<I, DOMAIN>,
    )
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn from(value: Event<'scope, H, DOMAIN, B, D, I>) -> Self {
        (value.handler, value.slot, value.handle)
    }
}

pub trait Sink<const DOMAIN: u8, B, D, I, H = Self>: Sized
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn closing<'scope>(event: Event<'scope, H, DOMAIN, B, D, I>);
}

impl<const DOMAIN: u8, B, D, I, H> Sink<DOMAIN, B, D, I, H> for set::Off
where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    fn closing(_: Event<'_, H, DOMAIN, B, D, I>) {}
}

pub(in crate::runtime) fn cancel<H, const DOMAIN: u8, B, D, I>(
    mut handler: pin::Pin<&mut H>,
    mut connection: scope::Access<'_, DOMAIN, B, false, D>,
    app: &mut H::Connection,
    handle: id::Handle<I, DOMAIN>,
) where
    H: Handler<DOMAIN, B, D, I>,
    B: stream::Recv,
    D: buffer::raw::Segment,
    I: id::Temporal,
{
    type Closing<H, const ID: u8, B, D, I> =
        <<H as Handler<ID, B, D, I>>::Events as Dispatch<H, ID, B, D, I>>::Closing;
    if <Closing<H, DOMAIN, B, D, I> as Select<H>>::ENABLED {
        set::Target::<Closing<H, DOMAIN, B, D, I>, H>::closing(Event {
            handler: handler.as_mut(),
            slot: Slot::new(app, connection.reborrow::<true>()),
            handle,
        });
    }
    <H::Events as Dispatch<H, DOMAIN, B, D, I>>::Release::cancel(handler, connection, handle);
}
