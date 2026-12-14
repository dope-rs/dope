use dope_core::dope_sys::io::reactor::event::Report;
use dope_net::link::egress::data;
use std::{convert::Infallible, mem, task};

use crate::network::{
    conn::{oneshot, pool},
    wire,
};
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
use lanes::{Lane, Reception};
use o3::base::time::Positive;
pub(crate) use sealed::links::Links;

use crate::{
    app::creation,
    client::{
        deadline,
        side::{self, mode::Mode, registry},
    },
};

mod lanes;
pub(super) mod refresh;
pub(super) mod turn;

type Book<'d, ID> = pool::Timers<'d, ID, deadline::Kind, Lane<'d>>;
type Entry<'a, 'd, ID> = pool::TimerEntry<'a, 'd, ID, deadline::Kind, Lane<'d>>;
type Head<'d> = Option<clock::Deadline<'d>>;

pub(crate) struct State<'d, ID: Identity, P, X>
where
    P: socket::Prepared,
    X: Mode<'d, ID>,
{
    book: Book<'d, ID>,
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

    fn side_at(state: &State<'d, ID, P, Self>) -> Head<'d>;

    fn earliest(state: &State<'d, ID, P, Self>) -> Head<'d> {
        first(state.book.earliest(), Self::side_at(state))
    }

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
            book: Book::try_new(capacity.count(), space).map_err(creation::Error::Heap)?,
            alarm: timer.try_alarm().map_err(creation::Error::Timer)?,
            io,
        })
    }
}

impl<'d, ID: Identity, P: socket::Prepared, X: Schedule<'d, ID, P>> State<'d, ID, P, X> {
    fn sync_book(&mut self, before: Head<'d>, target: ready::Target<'d>) {
        let after = self.book.earliest();
        if before != after {
            let other = X::side_at(self);
            update(&self.alarm, before, after, other, target);
        }
    }

    pub(crate) fn arm_after(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        self.arm_at(source, target, kind, now.clamp_add(window));
    }

    pub(in crate::client) fn arm_at(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
        kind: deadline::Fixed,
        at: clock::Deadline<'d>,
    ) {
        let before = self.book.earliest();
        Lane::arm_fixed(self.book.entry(source), kind, at);
        self.sync_book(before, target);
    }

    pub(in crate::client) fn ensure_after(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
        kind: deadline::Fixed,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        let before = self.book.earliest();
        let mut entry = self.book.entry(source);
        if entry
            .lane()
            .is_some_and(|lane| lane.fixed[kind.index()].is_some())
        {
            return;
        }
        Lane::arm_fixed(entry, kind, now.clamp_add(window));
        self.sync_book(before, target);
    }

    pub(in crate::client) fn cancel(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
        kind: deadline::Kind,
    ) {
        let Entry::Occupied(mut slot) = self.book.entry(source) else {
            return;
        };
        slot.lane().cancel(kind);
        let (removed, first) = slot.value();
        if first == kind {
            Lane::advance(slot);
            let after = X::earliest(self);
            if after.is_none_or(|next| next > removed) {
                set(&self.alarm, after, target);
            }
        }
    }

    pub(in crate::client) fn arm_inbound(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
        now: clock::Moment<'d>,
        seen: clock::Moment<'d>,
        window: Positive,
    ) {
        let before = self.book.earliest();
        let mut entry = self.book.entry(source);
        let since = entry.lane().map_or(now, |lane| lane.recv_since(now, seen));
        let recv = Reception {
            at: since.clamp_add(window),
            since,
        };
        let armed = (recv.at, deadline::Kind::Inbound);
        match entry {
            Entry::Occupied(mut slot) => {
                let lane = slot.lane();
                if lane.reception == Some(recv) {
                    return;
                }
                lane.reception = Some(recv);
                Lane::changed(slot, armed);
            }
            Entry::Vacant(slot) => slot.insert(armed).reception = Some(recv),
        }
        self.sync_book(before, target);
    }

    pub(in crate::client) fn clear(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
    ) {
        let before = self.book.earliest();
        if let Entry::Occupied(slot) = self.book.entry(source) {
            slot.commit(None);
            self.sync_book(before, target);
        }
    }

    pub(in crate::client) fn closing(
        &mut self,
        source: &crate::Control<'_, 'd, ID, impl wire::Spec>,
        target: ready::Target<'d>,
        now: clock::Moment<'d>,
        window: Positive,
    ) {
        let kind = deadline::Fixed::Send;
        let before = self.book.earliest();
        let mut entry = self.book.entry(source);
        let at = entry
            .lane()
            .and_then(|lane| lane.fixed[kind.index()])
            .unwrap_or_else(|| now.clamp_add(window));
        entry.reset((at, kind.kind())).fixed[kind.index()] = Some(at);
        self.sync_book(before, target);
    }
}

fn first<'d>(a: Head<'d>, b: Head<'d>) -> Head<'d> {
    a.into_iter().chain(b).min()
}

fn update<'d>(
    alarm: &timer::Alarm<'d>,
    before: Head<'d>,
    after: Head<'d>,
    other: Head<'d>,
    target: ready::Target<'d>,
) {
    let next = first(after, other);
    if first(before, other) != next {
        set(alarm, next, target);
    }
}

fn set<'d>(alarm: &timer::Alarm<'d>, deadline: Head<'d>, target: ready::Target<'d>) {
    match deadline {
        Some(deadline) => alarm.arm(deadline, wake::Address::from(target)),
        None => alarm.clear(),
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

    fn side_at(_: &State<'d, ID, P, Self>) -> Head<'d> {
        None
    }

    fn is_runnable(&self, _: &State<'d, ID, P, Self>) -> bool {
        false
    }

    fn has_io(_: &State<'d, ID, P, Self>) -> bool {
        false
    }
}

impl<'d, ID: Identity + 'd, P, I> Schedule<'d, ID, P> for side::Enabled<&registry::Table<'d, I, ID>>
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

    fn side_at(state: &State<'d, ID, P, Self>) -> Head<'d> {
        first(state.io.io.earliest(), state.io.retry)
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
    pub(in crate::client) fn sync(&mut self, before: Head<'d>, target: ready::Target<'d>) {
        let after = self.io.io.earliest();
        if before != after {
            let other = first(self.book.earliest(), self.io.retry);
            update(&self.alarm, before, after, other, target);
        }
    }

    fn retry_at(&mut self, after: Head<'d>, target: ready::Target<'d>) {
        let before = mem::replace(&mut self.io.retry, after);
        let other = first(self.book.earliest(), self.io.io.earliest());
        update(&self.alarm, before, after, other, target);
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
        self.retry_at(None, target);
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
        let at = self.io.attempts.defer(now);
        self.retry_at(Some(at), target);
    }

    pub(in crate::client) fn finish_retry(&mut self, deferred: bool, target: ready::Target<'d>) {
        if deferred || self.io.io.has_retries() {
            return;
        }
        self.resume_retry(target);
    }

    pub(in crate::client) fn resume_retry(&mut self, target: ready::Target<'d>) {
        self.io.attempts = super::Attempts::INITIAL;
        if self.io.retry.is_some() {
            self.retry_at(None, target);
        }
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
