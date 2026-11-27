use crate::runtime::mux::handler::hook::set;
use std::pin;

use crate::conn::{id, life, scope};
use crate::runtime::mux::handler;
use crate::runtime::mux::handler::hook::{
    data::release::Mode as _,
    set::{Dispatch, Select},
};
use crate::stream;
use handler::{Handler, Slot};

pub struct Event<'scope, 'd, H, const DOMAIN: u8, B, I>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    handler: pin::Pin<&'scope mut H>,
    slot: Slot<'scope, 'd, H::Connection, DOMAIN, B>,
    handle: id::Handle<I, DOMAIN>,
}

impl<'scope, 'd, H, const DOMAIN: u8, B, I> Event<'scope, 'd, H, DOMAIN, B, I>
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    /// Moves reconnect ownership while terminal packet protection stays retained.
    pub fn into_saved(mut self) -> (Self, Option<life::Reconnect>) {
        let saved = self.slot.transport().security().take_final();
        (self, saved)
    }
}

impl<'scope, 'd, H, const DOMAIN: u8, B, I> From<Event<'scope, 'd, H, DOMAIN, B, I>>
    for (
        pin::Pin<&'scope mut H>,
        Slot<'scope, 'd, H::Connection, DOMAIN, B>,
        id::Handle<I, DOMAIN>,
    )
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn from(value: Event<'scope, 'd, H, DOMAIN, B, I>) -> Self {
        (value.handler, value.slot, value.handle)
    }
}

pub trait Sink<'d, const DOMAIN: u8, B, I, H = Self>: Sized
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn closing<'scope>(event: Event<'scope, 'd, H, DOMAIN, B, I>);
}

impl<'d, const DOMAIN: u8, B, I, H> Sink<'d, DOMAIN, B, I, H> for set::Off
where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    fn closing(_: Event<'_, 'd, H, DOMAIN, B, I>) {}
}

pub(in crate::runtime) fn cancel<'d, H, const DOMAIN: u8, B, I>(
    mut handler: pin::Pin<&mut H>,
    mut connection: scope::Access<'_, 'd, DOMAIN, B, false>,
    app: &mut H::Connection,
    handle: id::Handle<I, DOMAIN>,
) where
    H: Handler<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    type Closing<'d, H, const ID: u8, B, I> =
        <<H as Handler<'d, ID, B, I>>::Events as Dispatch<'d, H, ID, B, I>>::Closing;
    if <Closing<'d, H, DOMAIN, B, I> as Select<H>>::ENABLED {
        set::Target::<Closing<'d, H, DOMAIN, B, I>, H>::closing(Event {
            handler: handler.as_mut(),
            slot: Slot::new(app, connection.reborrow::<true>()),
            handle,
        });
    }
    <H::Events as Dispatch<'d, H, DOMAIN, B, I>>::Release::cancel(handler, connection, handle);
}
