use std::{ops, pin, time};

use crate::runtime::mux::handler::hook::{
    data::{datagram, stream},
    life::{
        close::{self, Sink as _},
        closing, early, ready,
    },
    set::{Dispatch, Select, Target},
};
use datagram::Sink as _;
use early::Sink as _;
use ready::Sink as _;
use stream::Sink as _;

use crate::stream::Recv;
use crate::{
    conn,
    runtime::{brand, mux, routing::registry},
};
use conn::id;
use mux::{auth, handler, router};
use router::drive;

struct Notification<'scope, 'd, H, const DOMAIN: u8, B, I>
where
    H: handler::Handler<'d, DOMAIN, B, I>,
    B: Recv,
    I: id::Temporal,
{
    handle: id::Handle<I, DOMAIN>,
    sink: pin::Pin<&'scope mut H>,
    conn: conn::scope::Access<'scope, 'd, DOMAIN, B, false>,
    application: &'scope mut Option<H::Connection>,
    phase: &'scope mut registry::Notification,
    stream_first: &'scope mut bool,
    at: I::Observation,
}

impl<'d, H, const DOMAIN: u8, B, I, E> Notification<'_, 'd, H, DOMAIN, B, I>
where
    H: handler::Handler<'d, DOMAIN, B, I, Events = E>,
    E: Dispatch<'d, H, DOMAIN, B, I>,
    B: Recv,
    I: id::Temporal,
{
    const PULL_DATAGRAM: bool =
        <Target<E::Datagram, H> as datagram::Sink<'d, DOMAIN, B, I, H>>::PULL;
    const PULL_STREAM: bool = <Target<E::Stream, H> as stream::Sink<'d, DOMAIN, B, I, H>>::PULL;

    fn pull<const DATAGRAM: bool, const STREAM: bool>(&mut self) -> ops::ControlFlow<()> {
        let events = self.conn.events();
        if DATAGRAM && events.has_datagram() || STREAM && events.has_stream() {
            self.conn.application().ready();
        }
        ops::ControlFlow::Continue(())
    }

    fn datagram(&mut self) -> ops::ControlFlow<()> {
        if Self::PULL_DATAGRAM {
            return self.pull::<true, false>();
        }
        let Some(data) = self.conn.datagrams().recv() else {
            return ops::ControlFlow::Continue(());
        };
        *self.stream_first = true;
        if let Some(app) = E::Datagram::application(self.application) {
            Target::<E::Datagram, H>::datagram(datagram::Event::new((
                self.sink.as_mut(),
                handler::Slot::new(app, self.conn.reborrow::<true>()),
                self.handle,
                data,
                self.at,
            )));
        }
        ops::ControlFlow::Break(())
    }

    /// Early deferrals retain their event without rearming its notification.
    fn stream(&mut self) -> ops::ControlFlow<()> {
        if Self::PULL_STREAM {
            return self.pull::<false, true>();
        }
        let Some(mut selected) = self.conn.select_stream() else {
            return ops::ControlFlow::Continue(());
        };
        *self.stream_first = false;
        let ready = *self.phase == registry::Notification::Ready;
        let action = if let Some(app) = E::Stream::application(self.application) {
            let (connection, event) = selected.lend();
            let event = stream::Event::new((
                self.sink.as_mut(),
                handler::Slot::new(app, connection),
                self.handle,
                event,
                self.at,
            ));
            if ready {
                Target::<E::Stream, H>::stream(event)
            } else {
                Target::<E::Stream, H>::early(event)
            }
        } else {
            mux::Disposition::Accept
        };
        let accept = action == mux::Disposition::Accept;
        selected.finish(accept);
        if ready || accept {
            ops::ControlFlow::Break(())
        } else {
            ops::ControlFlow::Continue(())
        }
    }

    fn data(&mut self) -> ops::ControlFlow<()> {
        if Self::PULL_DATAGRAM && Self::PULL_STREAM {
            return self.pull::<true, true>();
        }
        let first = *self.phase == registry::Notification::Ready && *self.stream_first;
        if !first {
            self.datagram()?;
        }
        self.stream()?;
        if first {
            self.datagram()?;
        }
        ops::ControlFlow::Continue(())
    }

    fn dispatch(&mut self) {
        if self.conn.view().lifecycle().is_closing() {
            let Some(mut app) = self.application.take() else {
                return;
            };
            closing::cancel(
                self.sink.as_mut(),
                self.conn.reborrow::<false>(),
                &mut app,
                self.handle,
            );
            Target::<E::Close, H>::close(close::Event::new((
                self.sink.as_mut(),
                handler::Close::new(self.conn.brand().reborrow(), self.at.into()),
                app,
                self.handle,
            )));
            return;
        }
        if matches!(self.conn.events().early(), conn::Early::Rejected) {
            if let Some(app) = E::Early::application(self.application) {
                Target::<E::Early, H>::rejected(early::Event::new((
                    self.sink.as_mut(),
                    app,
                    self.handle,
                )));
            }
            self.conn.events().mark(conn::Effects::NOTIFY);
            return;
        }
        if self.conn.view().lifecycle().is_ready() && *self.phase != registry::Notification::Ready {
            *self.phase = registry::Notification::Ready;
            if let Some(app) = E::Established::application(self.application) {
                Target::<E::Established, H>::established(ready::Event::new(
                    self.sink.as_mut(),
                    handler::Slot::new(app, self.conn.reborrow::<true>()),
                    self.handle,
                    self.at,
                    self.phase,
                ));
            }
            if *self.phase == registry::Notification::Ready {
                self.conn.events().mark(conn::Effects::NOTIFY);
            }
            return;
        }
        if self.data().is_break() {
            self.conn.events().mark(conn::Effects::NOTIFY);
        }
    }
}

pub(in crate::runtime::mux) fn notify<
    'd,
    A: auth::Mode<'d, DOMAIN>,
    H: handler::Handler<'d, DOMAIN, B, A::Identity>,
    const DOMAIN: u8,
    B: Recv,
>(
    turn: &mut router::Turn<'_, 'd, A, H, DOMAIN, B>,
    at: <A::Identity as id::Temporal>::Observation,
) -> drive::Step {
    let now = Into::<time::Instant>::into(at);
    brand::Token::with_mut(turn, |scope, turn| {
        let state = &mut *turn.state;
        let binding = &mut state.binding;
        registry::Scope::with(&mut state.registry, |mut slots| {
            let Some(key) = slots.pop_front::<{ mux::NOTIFY_QUEUE }>() else {
                return drive::Step::Idle;
            };
            let handle = slots.handle(binding.domain, key);
            let (conn, application, phase, stream_first) =
                slots.notification(key, scope.reborrow());
            Notification {
                handle,
                sink: turn.handler.as_mut(),
                conn,
                application,
                phase,
                stream_first,
                at,
            }
            .dispatch();
            router::State::<A, H::Connection, DOMAIN, B>::reconcile(
                scope, &mut slots, key, binding, now, None,
            );
            drive::Step::Driven
        })
    })
}
