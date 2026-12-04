use std::{convert::Infallible, pin::Pin};

use dope_core::driver::{self, route::Identity};

use crate::network::listener::handler::Application;
use crate::network::{listener::conn, wire::terminal};

pub trait Select<A> {
    type Target;
    fn get(app: Pin<&mut A>) -> Option<Pin<&mut Self::Target>>;
}

pub struct Enabled;

impl<A> Select<A> for Enabled {
    type Target = A;

    fn get(app: Pin<&mut A>) -> Option<Pin<&mut A>> {
        Some(app)
    }
}

impl<A> Select<A> for () {
    type Target = Infallible;

    fn get(_: Pin<&mut A>) -> Option<Pin<&mut Infallible>> {
        None
    }
}

pub enum Wake {
    Activate,
    Sent,
    Discarded,
    Eof(terminal::End),
}

pub trait Activity<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut A::Conn,
        ctx: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        driver: &mut driver::Local<'d>,
        reason: Wake,
    );
}

impl<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> Activity<'w, 'd, ID, A> for Infallible {
    fn wake(
        self: Pin<&mut Self>,
        _: &mut A::Conn,
        _: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        _: &mut driver::Local<'d>,
        _: Wake,
    ) {
        match *self {}
    }
}

pub enum End<'a, 'd, ID: Identity> {
    Closing(conn::Id<'d, ID>),
    Retired(conn::Retired<'a, 'd, ID>),
}

pub trait Closing<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> {
    fn closing(self: Pin<&mut Self>, state: &mut A::Conn, end: End<'_, 'd, ID>);
}

impl<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> Closing<'w, 'd, ID, A> for Infallible {
    fn closing(self: Pin<&mut Self>, _: &mut A::Conn, _: End<'_, 'd, ID>) {
        match *self {}
    }
}

impl Wake {
    pub fn dispatch<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>>(
        self,
        app: Pin<&mut A>,
        state: &mut A::Conn,
        ctx: conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
        driver: &mut driver::Local<'d>,
    ) {
        if let Some(handler) = A::Activity::get(app) {
            handler.wake(state, ctx, driver, self);
        }
    }
}

impl<'d, ID: Identity> End<'_, 'd, ID> {
    pub fn dispatch<'w, A: Application<'w, 'd, ID>>(self, app: Pin<&mut A>, state: &mut A::Conn)
    where
        'd: 'w,
    {
        if let Some(handler) = A::Closing::get(app) {
            handler.closing(state, self);
        }
    }
}
