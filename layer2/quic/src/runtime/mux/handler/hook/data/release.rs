use crate::runtime::mux::handler::hook::Boundary;
use o3::buffer::hold::evidence;
use std::pin;

use crate::conn::{id, scope};
use crate::runtime::mux::handler::hook::set;
use crate::runtime::mux::{app, handler::Handler};
use crate::stream::{self, release, send::admit};

pub trait Mode<'d, H, const DOMAIN: u8, B, I: id::Temporal>: Boundary {
    type Evidence: release::Mode;

    /// Returns application send owners while packet protection remains retained.
    fn cancel(
        handler: pin::Pin<&mut H>,
        conn: scope::Access<'_, 'd, DOMAIN, B, false>,
        handle: id::Handle<I, DOMAIN>,
    ) where
        B: stream::Recv;

    fn release(
        handler: pin::Pin<&mut H>,
        handle: id::Handle<I, DOMAIN>,
        proof: <Self::Evidence as evidence::Mode>::Projection,
        source: admit::Source,
        cause: release::Cause,
    ) -> app::Readiness;
}

impl<'d, H, const DOMAIN: u8, B, I: id::Temporal> Mode<'d, H, DOMAIN, B, I> for set::Off {
    type Evidence = evidence::Off;

    fn cancel(
        _: pin::Pin<&mut H>,
        mut conn: scope::Access<'_, 'd, DOMAIN, B, false>,
        _: id::Handle<I, DOMAIN>,
    ) where
        B: stream::Recv,
    {
        conn.release(&mut release::Ignore);
    }

    fn release(
        _: pin::Pin<&mut H>,
        _: id::Handle<I, DOMAIN>,
        proof: evidence::Off,
        _: admit::Source,
        _: release::Cause,
    ) -> app::Readiness {
        let evidence::Off = proof;
        app::Readiness::Preserve
    }
}

impl<'d, H, const DOMAIN: u8, B, I> Mode<'d, H, DOMAIN, B, I> for set::On
where
    H: Sink<'d, DOMAIN, B, I>,
    B: stream::Recv,
    I: id::Temporal,
{
    type Evidence = evidence::On;

    fn cancel(
        mut handler: pin::Pin<&mut H>,
        mut conn: scope::Access<'_, 'd, DOMAIN, B, false>,
        handle: id::Handle<I, DOMAIN>,
    ) {
        conn.release(&mut |release| match H::release(Event::new((
            handler.as_mut(),
            handle,
            release,
        ))) {
            app::Readiness::Preserve | app::Readiness::Idle | app::Readiness::Ready => (),
        });
    }

    fn release(
        handler: pin::Pin<&mut H>,
        handle: id::Handle<I, DOMAIN>,
        proof: <evidence::On as evidence::Mode>::Projection,
        source: admit::Source,
        cause: release::Cause,
    ) -> app::Readiness {
        H::release(Event::new((
            handler,
            handle,
            release::Event {
                source,
                charge: proof,
                cause,
            },
        )))
    }
}

pub type Event<'scope, H, const DOMAIN: u8, I> = crate::runtime::mux::handler::hook::Event<
    (
        pin::Pin<&'scope mut H>,
        id::Handle<I, DOMAIN>,
        release::Event,
    ),
    8,
>;

pub trait Sink<'d, const DOMAIN: u8, B, I>: Handler<'d, DOMAIN, B, I>
where
    B: stream::Recv,
    I: id::Temporal,
{
    fn release<'scope>(event: Event<'scope, Self, DOMAIN, I>) -> app::Readiness;
}
