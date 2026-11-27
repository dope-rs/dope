use std::task;

use dope_core::{
    driver::{
        self,
        life::{self, finish::Finish},
        route::{Identity, table},
        schedule::{
            clock::{self, timer},
            maint,
            ready::{self, wake},
        },
    },
    io::{self, socket},
};
use crate::network::{connection::{oneshot, slot::types}, wire};
pub(crate) use links::Links;
use o3::base::time::Positive;

use crate::{
    app::creation,
    client::{
        app::{self, resume},
        conn::{self, engine},
        deadline::{self, book},
        side,
        side::{mode::Mode, registry},
    },
};

pub(super) mod refresh;
pub(super) mod turn;

pub(crate) struct State<'d, ID: Identity, P, X>
where
    P: socket::Prepared,
    X: Mode<'d, ID>,
{
    book: book::Book<'d, ID>,
    alarm: timer::Alarm<'d>,
    pub(in crate::client) io: X::Transport<P>,
}

pub(in crate::client) enum Observation<'d> {
    Quiescent,
    Awaiting {
        window: Positive,
        seen: clock::Moment<'d>,
    },
}

pub(in crate::client) trait Inspection<'d, ID: Identity, A>
where
    A: app::Application<'d, ID>,
{
    const RESUMABLE: bool = false;

    fn wake(_: &mut A, _: &mut engine::Slot<'_, 'd, ID, A>) -> bool {
        false
    }

    fn inspect<O>(
        app: &A,
        conn: conn::Ref<'_, 'd, ID, A::Wire, A::Conn, O>,
        base: Positive,
        driver: &mut driver::Local<'d>,
    ) -> Observation<'d>;
}

impl<'d, ID: Identity, A> Inspection<'d, ID, A> for resume::Complete
where
    A: app::Receive<'d, ID, Continuation = Self> + app::Application<'d, ID>,
{
    fn inspect<O>(
        _: &A,
        _: conn::Ref<'_, 'd, ID, A::Wire, A::Conn, O>,
        _: Positive,
        _: &mut driver::Local<'d>,
    ) -> Observation<'d> {
        Observation::Quiescent
    }
}

impl<'d, ID: Identity, A> Inspection<'d, ID, A> for resume::Retained
where
    A: app::Resumable<'d, ID, Continuation = Self> + app::Application<'d, ID>,
{
    const RESUMABLE: bool = true;

    fn wake(app: &mut A, slot: &mut engine::Slot<'_, 'd, ID, A>) -> bool {
        let Some(conn) = slot.state.conn_mut() else { return false };
        let ready = matches!(app::Resumable::wake(app, conn), app::Wake::Ready);
        if ready && !slot.is_closing() {
            slot.state.work.request_next();
        }
        ready
    }

    fn inspect<O>(
        app: &A,
        conn: conn::Ref<'_, 'd, ID, A::Wire, A::Conn, O>,
        base: Positive,
        driver: &mut driver::Local<'d>,
    ) -> Observation<'d> {
        let seen = conn.last_recv();
        match app::Resumable::inbound(app, conn, base, driver) {
            app::Inbound::Quiescent => Observation::Quiescent,
            app::Inbound::Awaiting(window) => Observation::Awaiting { window, seen },
        }
    }
}

pub(crate) trait Schedule<'d, ID: Identity, P>:
    Mode<'d, ID> + Sized
where
    P: socket::Prepared,
{
    fn expire(
        &self,
        _: &mut State<'d, ID, P, Self>,
        _: clock::Moment<'d>,
        _: maint::Work<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {}

    fn finish(&self, _: &mut State<'d, ID, P, Self>, _: &mut Finish<'_, 'd, impl io::Report>) {}

    fn earliest(state: &State<'d, ID, P, Self>) -> Option<clock::Deadline<'d>>;

    fn is_runnable(&self, state: &State<'d, ID, P, Self>) -> bool;

    fn has_io(state: &State<'d, ID, P, Self>) -> bool;
}

impl<'d, ID: Identity, P, X> State<'d, ID, P, X>
where
    P: socket::Prepared,
    X: Mode<'d, ID>,
{
    fn try_new(
        capacity: table::Capacity,
        io: X::Transport<P>,
        timer: timer::Timer<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            book: book::Book::try_new(capacity).map_err(creation::Error::Heap)?,
            alarm: timer.try_alarm().map_err(creation::Error::Timer)?,
            io,
        })
    }
}

impl<'d, ID: Identity, P, X> State<'d, ID, P, X>
where
    P: socket::Prepared,
    X: Schedule<'d, ID, P>,
{
    pub(crate) fn arm_after<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
        kind: deadline::Fixed, now: clock::Moment<'d>, window: Positive,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.arm_after(source, kind, now, window);
        self.sync(before, target);
    }

    pub(in crate::client) fn ensure_after<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
        kind: deadline::Fixed, now: clock::Moment<'d>, window: Positive,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.ensure_after(source, kind, now, window);
        self.sync(before, target);
    }

    pub(in crate::client) fn cancel<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
        kind: deadline::Kind,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.cancel(source, kind);
        self.sync(before, target);
    }

    pub(in crate::client) fn arm_inbound<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
        now: clock::Moment<'d>, seen: Option<clock::Moment<'d>>, window: Positive,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.arm_inbound(source, now, seen, window);
        self.sync(before, target);
    }
    pub(in crate::client) fn clear<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.clear(source);
        self.sync(before, target);
    }

    pub(in crate::client) fn closing<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
        now: clock::Moment<'d>, window: Positive,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.closing(source, now, window);
        self.sync(before, target);
    }

    pub(in crate::client) fn arm_at<'w, W: wire::Spec + 'w + 'd>(
        &mut self, source: &types::Control<'w, 'd, ID, W>, target: ready::Target<'d>,
        kind: deadline::Fixed, at: clock::Deadline<'d>,
    ) where 'd: 'w, ID: 'w {
        let before = X::earliest(self);
        self.book.arm_at(source, kind, at);
        self.sync(before, target);
    }

    pub(in crate::client) fn rearm(&mut self, target: ready::Target<'d>) {
        let deadline = X::earliest(self);
        self.set(deadline, target);
    }

    pub(in crate::client) fn sync(&mut self, before: Option<clock::Deadline<'d>>, target: ready::Target<'d>) {
        let after = X::earliest(self);
        if before != after {
            self.set(after, target);
        }
    }

    fn set(&mut self, deadline: Option<clock::Deadline<'d>>, target: ready::Target<'d>) {
        match deadline {
            Some(deadline) => {
                let wake = wake::Waker::from(target);
                self.alarm.arm(deadline, wake);
            }
            None => self.alarm.clear(),
        }
    }
}

impl<'d, ID: Identity, P> Schedule<'d, ID, P> for side::Disabled
where
    P: socket::Prepared,
{
    fn earliest(state: &State<'d, ID, P, side::Disabled>) -> Option<clock::Deadline<'d>> {
        state.book.earliest()
    }

    fn is_runnable(&self, _: &State<'d, ID, P, Self>) -> bool {
        false
    }

    fn has_io(_: &State<'d, ID, P, Self>) -> bool {
        false
    }
}

impl<'r, 'd, ID: Identity + 'd, P, I> Schedule<'d, ID, P>
    for side::Enabled<&'r registry::Registry<'d, I, ID>>
where
    P: socket::Prepared,
    I: registry::Intent<'d, ID>,
{
    fn finish(&self, state: &mut State<'d, ID, P, Self>, proof: &mut Finish<'_, 'd, impl io::Report>) {
        if proof.is_forced() {
            self.registry.close_intake();
            while let registry::Rejection::Settled = self.registry.reject() {}
            state.finish(proof, self.registry);
        }
    }

    fn expire(
        &self,
        state: &mut State<'d, ID, P, Self>,
        now: clock::Moment<'d>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        while let Some(lease) = work.lease() {
            let Some(progress) = state.io.io.expire_one(now, driver) else { return };
            let () = lease.into_parts().1;
            match progress {
                oneshot::Progress::Complete { authority, result } => {
                    self.registry.complete(authority, result.map_err(side::Error::Delivery));
                }
                oneshot::Progress::Pending => {}
                oneshot::Progress::Idle => return,
            }
        }
    }

    fn earliest(
        state: &State<'d, ID, P, side::Enabled<&'r registry::Registry<'d, I, ID>>>,
    ) -> Option<clock::Deadline<'d>> {
        state
            .book
            .earliest()
            .into_iter()
            .chain(state.io.io.earliest())
            .chain(state.io.retry)
            .min()
    }

    fn is_runnable(&self, state: &State<'d, ID, P, Self>) -> bool {
        let pending = self.registry.pending();
        pending.ready
            || pending.cancel
            || (state.io.retry.is_none() && (pending.deferred || state.io.io.has_retries()))
    }

    fn has_io(state: &State<'d, ID, P, Self>) -> bool {
        state.io.io.has_io()
    }
}

impl<'d, ID: Identity + 'd, P, I> State<'d, ID, P, side::Enabled<&registry::Registry<'d, I, ID>>>
where
    P: socket::Prepared,
    I: registry::Intent<'d, ID>,
{
    pub(in crate::client) fn has_retries(&self) -> bool {
        self.io.io.has_retries()
    }

    pub(in crate::client) fn retry_ready(
        &mut self,
        now: clock::Moment<'d>,
        target: ready::Target<'d>,
    ) -> task::Poll<()> {
        let Some(at) = self.io.retry else {
            return task::Poll::Ready(());
        };
        if at > now {
            return task::Poll::Pending;
        }
        let before = Schedule::earliest(self);
        self.io.retry = None;
        self.sync(before, target);
        task::Poll::Ready(())
    }

    pub(in crate::client) fn defer_retry(
        &mut self,
        now: clock::Moment<'d>,
        target: ready::Target<'d>,
    ) {
        if self.io.retry.is_some() {
            return;
        }
        let before = Schedule::earliest(self);
        self.io.retry = Some(self.io.attempts.defer(now));
        self.sync(before, target);
    }

    pub(in crate::client) fn finish_retry(&mut self, deferred: bool, target: ready::Target<'d>) {
        if deferred || self.io.io.has_retries() {
            return;
        }
        self.resume_retry(target);
    }

    pub(in crate::client) fn resume_retry(&mut self, target: ready::Target<'d>) {
        self.io.attempts = super::Attempts::INITIAL;
        if self.io.retry.is_none() {
            return;
        }
        let before = Schedule::earliest(self);
        self.io.retry = None;
        self.sync(before, target);
    }

    pub(in crate::client) fn cancel_next(
        &mut self,
        cursor: &mut u32,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Option<oneshot::Progress<side::Ticket<'d, ID>>> {
        self.io.io.cancel_next(cursor, driver)
    }

    pub(in crate::client) fn finish(
        &mut self,
        proof: &mut Finish<'_, 'd, impl io::Report>,
        registry: &registry::Registry<'d, I, ID>,
    ) {
        let mut cursor = 0;
        while let Some(ticket) = self.io.io.finish_next(&mut cursor, proof) {
            registry.complete(ticket, Err(side::Error::ForcedShutdown));
        }
    }
}

mod links;
