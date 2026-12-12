use std::{convert::Infallible, marker::PhantomData, pin::Pin};

use dope_core::driver::{self, route::Identity};

use crate::network::listener::{Context, handler::Application};
use crate::network::{conn::Cause, listener::conn, wire::terminal};

pub trait Select<A> {
    type Target;
    type Send;
    fn get(app: Pin<&mut A>) -> Option<Pin<&mut Self::Target>>;
}

pub struct Enabled<S = ()>(PhantomData<fn() -> S>);

impl<A, S> Select<A> for Enabled<S> {
    type Target = A;
    type Send = S;

    fn get(app: Pin<&mut A>) -> Option<Pin<&mut A>> {
        Some(app)
    }
}

impl<A> Select<A> for () {
    type Target = Infallible;
    type Send = ();

    fn get(_: Pin<&mut A>) -> Option<Pin<&mut Infallible>> {
        None
    }
}

pub trait Sent<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> {
    type Work;

    fn select(state: &A::Conn) -> Option<Self::Work>;

    fn resume(
        work: Self::Work,
        app: Pin<&mut A>,
        state: &mut A::Conn,
        ctx: Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
    );
}

impl<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> Sent<'w, 'd, ID, A> for () {
    type Work = Wake;

    fn select(_: &A::Conn) -> Option<Self::Work> {
        A::NOTIFY.then_some(Wake::Sent)
    }

    fn resume(
        work: Self::Work,
        app: Pin<&mut A>,
        state: &mut A::Conn,
        ctx: Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
    ) {
        work.dispatch::<ID, A>(app, state, ctx, driver);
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
        ctx: Context<'_, 'w, 'd, ID, A>,
        driver: &mut driver::Local<'d>,
        reason: Wake,
    );
}

impl<'w, 'd: 'w, ID: Identity, A: Application<'w, 'd, ID>> Activity<'w, 'd, ID, A> for Infallible {
    fn wake(
        self: Pin<&mut Self>,
        _: &mut A::Conn,
        _: Context<'_, 'w, 'd, ID, A>,
        _: &mut driver::Local<'d>,
        _: Wake,
    ) {
        match *self {}
    }
}

pub enum End<'a, 'd, ID: Identity> {
    Closing { id: conn::Id<'d, ID>, cause: Cause },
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
        ctx: Context<'_, 'w, 'd, ID, A>,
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
