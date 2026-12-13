use dope_core::dope_sys::io::reactor::event::Report;
use dope_net::link::egress::data;
use std::{convert::Infallible, task};

use crate::network::{conn::oneshot, wire};
use dope_core::{
    driver::{
        life::{self, finish::Finish},
        route::{self, Identity, table},
        schedule::{
            clock::{self, timer},
            maint,
            ready::{self, wake},
        },
    },
    io::socket,
};
use o3::base::time::Positive;
pub(crate) use sealed::links::Links;

use crate::{
    app::creation,
    client::{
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

pub(crate) trait Schedule<'d, ID: Identity, P>: Mode<'d, ID> + Sized
where
    P: socket::Prepared,
{
    type Side: Copy;
    const SIDE: Option<Self::Side>;

    fn expire(
        &self,
        side: Self::Side,
        state: &mut State<'d, ID, P, Self>,
        now: clock::Moment<'d>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );

    fn finish(
        &self,
        side: Self::Side,
        state: &mut State<'d, ID, P, Self>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    );

    fn earliest(state: &State<'d, ID, P, Self>) -> Option<clock::Deadline<'d>>;

    fn is_runnable(&self, state: &State<'d, ID, P, Self>) -> bool;

    fn has_io(state: &State<'d, ID, P, Self>) -> bool;
}

impl<'d, ID: Identity, P, X> State<'d, ID, P, X>
where
    P: socket::Prepared,
    X: Mode<'d, ID>,
{
    pub(in crate::client::conn::engine) fn try_new(
        capacity: table::Capacity,
        space: route::Space<'d, ID>,
        io: X::Transport<P>,
        timer: timer::Timer<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            book: book::Book::try_new(capacity, space).map_err(creation::Error::Heap)?,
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
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        self.arm_at(source, target, kind, now.clamp_add(window));
    }

    pub(in crate::client) fn ensure_after<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let before = X::earliest(self);
        self.book.ensure_after(source, kind, now, window);
        self.sync(before, target);
    }

    pub(in crate::client) fn cancel<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        kind: deadline::Kind,
    ) where
        'd: 'w,
        ID: 'w,
    {
        if let Some(removed) = self.book.cancel(source, kind) {
            let after = X::earliest(self);
            if after.is_none_or(|next| next > removed) {
                self.set(after, target);
            }
        }
    }

    pub(in crate::client) fn arm_inbound<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        now: clock::Moment<'d>,
        seen: Option<clock::Moment<'d>>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let before = X::earliest(self);
        self.book.arm_inbound(source, now, seen, window);
        self.sync(before, target);
    }
    pub(in crate::client) fn clear<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let before = X::earliest(self);
        self.book.clear(source);
        self.sync(before, target);
    }

    pub(in crate::client) fn closing<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let before = X::earliest(self);
        self.book.closing(source, now, window);
        self.sync(before, target);
    }

    pub(in crate::client) fn arm_at<'w, W: wire::Spec + 'w + 'd>(
        &mut self,
        source: &crate::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        kind: deadline::Fixed,
        at: clock::Deadline<'d>,
    ) where
        'd: 'w,
        ID: 'w,
    {
        let before = X::earliest(self);
        self.book.arm_at(source, kind, at);
        self.sync(before, target);
    }

    pub(in crate::client) fn rearm(&mut self, target: ready::Target<'d>) {
        let deadline = X::earliest(self);
        self.set(deadline, target);
    }

    pub(in crate::client) fn sync(
        &mut self,
        before: Option<clock::Deadline<'d>>,
        target: ready::Target<'d>,
    ) {
        let after = X::earliest(self);
        if before != after {
            self.set(after, target);
        }
    }

    fn set(&mut self, deadline: Option<clock::Deadline<'d>>, target: ready::Target<'d>) {
        match deadline {
            Some(deadline) => {
                let wake = wake::Address::from(target);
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
    type Side = Infallible;
    const SIDE: Option<Self::Side> = None;

    fn expire(
        &self,
        side: Infallible,
        _: &mut State<'d, ID, P, Self>,
        _: clock::Moment<'d>,
        _: maint::Work<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        match side {}
    }

    fn finish(
        &self,
        side: Infallible,
        _: &mut State<'d, ID, P, Self>,
        _: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        match side {}
    }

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
    for side::Enabled<&'r registry::Table<'d, I, ID>>
where
    P: socket::Prepared,
    I: data::StableOwner<'d> + 'd,
{
    type Side = ();
    const SIDE: Option<Self::Side> = Some(());

    fn finish(
        &self,
        _: (),
        state: &mut State<'d, ID, P, Self>,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        if proof.is_forced() {
            self.registry.close_intake();
            while let registry::Rejection::Settled = self.registry.reject() {}
            state.finish(proof, self.registry);
        }
    }

    fn expire(
        &self,
        _: (),
        state: &mut State<'d, ID, P, Self>,
        now: clock::Moment<'d>,
        work: maint::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        while let Some(lease) = work.lease() {
            let Some(progress) = state.io.io.expire_one(now, driver) else {
                return;
            };
            let () = lease.into_parts().1;
            match progress {
                oneshot::Progress::Complete {
                    authority: ticket,
                    result,
                } => {
                    self.registry
                        .complete(ticket, result.map_err(side::Error::Delivery));
                }
                oneshot::Progress::Pending => {}
                oneshot::Progress::Idle => return,
            }
        }
    }

    fn earliest(
        state: &State<'d, ID, P, side::Enabled<&'r registry::Table<'d, I, ID>>>,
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

impl<'d, ID: Identity + 'd, P, I> State<'d, ID, P, side::Enabled<&registry::Table<'d, I, ID>>>
where
    P: socket::Prepared,
    I: data::StableOwner<'d> + 'd,
{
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

    pub(in crate::client) fn finish(
        &mut self,
        proof: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
        registry: &registry::Table<'d, I, ID>,
    ) {
        let mut cursor = 0;
        while let Some(ticket) = self.io.io.finish_next(&mut cursor, proof) {
            registry.complete(ticket, Err(side::Error::ForcedShutdown));
        }
    }
}

mod sealed;
