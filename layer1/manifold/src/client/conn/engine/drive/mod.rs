use crate::client::conn::engine::{
    Peers,
    liveness::turn,
    ops::{close, fail, opens},
    transfer::send,
};
use crate::{
    app::env,
    client::{
        app, attempt,
        side::{complete::Complete, mode::Mode},
    },
    network::wire::{self, open::Runtime},
};
use dope_core::{
    dope_sys::io::reactor::event::Report,
    driver::{
        self, life,
        route::Identity,
        schedule::{
            self,
            clock::{self, timer},
            ready,
        },
    },
};
use std::{
    task::{self, Poll},
    time,
};

pub(super) mod policy;

pub(crate) struct Drive<'d, ID: Identity> {
    backoff: timer::Alarm<'d>,
    pub(in crate::client::conn::engine) retry: timer::Alarm<'d>,
    attempts: Attempts,
    phase: u8,
    slot: ready::Slot<'d, ID>,
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::client) struct Attempts(u8);

impl Attempts {
    pub(in crate::client) const INITIAL: Self = Self(0);
    const MAX_SHIFT: u8 = 10;

    pub(in crate::client) const fn retry_millis(self) -> u64 {
        1_u64 << self.0 as u32
    }

    /// Advances this attempt count and returns the exact retry instant it schedules.
    pub(in crate::client) fn defer<'d>(&mut self, now: clock::Moment<'d>) -> clock::Deadline<'d> {
        let at = now.clamp_add(time::Duration::from_millis(self.retry_millis()));
        self.advance();
        at
    }

    pub(in crate::client) fn advance(&mut self) {
        if self.0 < Self::MAX_SHIFT {
            self.0 += 1;
        }
    }
}

impl<'d, ID: Identity> Drive<'d, ID> {
    pub(in crate::client::conn::engine) fn new(
        timer: timer::Timer<'d>,
        slot: ready::Slot<'d, ID>,
    ) -> Result<Self, timer::Exhausted> {
        Ok(Self {
            backoff: timer.try_alarm()?,
            retry: timer.try_alarm()?,
            attempts: Attempts::INITIAL,
            phase: 0,
            slot,
        })
    }

    pub(in crate::client) fn target(&self) -> ready::Target<'d> {
        self.slot.target()
    }

    pub(crate) fn activate(&self) {
        self.slot.activate();
    }

    fn retry_ready(&mut self, driver: &mut driver::Local<'d>) -> task::Poll<()> {
        if !self.retry.is_armed() {
            return task::Poll::Ready(());
        }
        let now = driver.driver_ref().clock().now();
        self.retry.poll(now, self.slot.target().into())
    }

    fn defer_retry(&mut self, now: clock::Moment<'d>) {
        self.retry
            .arm(self.attempts.defer(now), self.slot.target().into());
    }

    pub(in crate::client::conn::engine) fn reset_retry(&mut self) {
        self.attempts = Attempts::INITIAL;
    }

    pub(in crate::client::conn::engine) fn stop(&mut self) {
        self.backoff.clear();
        self.retry.clear();
    }

    pub(super) fn run<'w, N, S, E, X, F>(
        &mut self,
        peers: &mut Peers<'w, 'd, ID, N, S, E, X, F>,
        work: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
        mut active: bool,
    ) where
        'd: 'w,
        ID: 'd,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        N: app::Application<'w, 'd, E::Wire, ID>,
        N::Requests: send::Policy<'w, 'd, E::Wire, ID, N>,
        N::Failure: fail::Fail<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        S: attempt::Control<'d, E::Transport, ID>,
        S::Error: attempt::Report<'w, 'd, E::Wire, ID, N, S::Receipt>,
        S::Mode: close::Finalize<'w, 'd, E::Wire, ID, N, S, E::Transport>,
        X: Complete<'d, ID, <E::Transport as dope_net::Transport>::Prepared>,
        Peers<'w, 'd, ID, N, S, E, X, F>: opens::Phase<'d, ID>,
    {
        let cancel = <Peers<'w, 'd, ID, N, S, E, X, F> as opens::Phase<'d, ID>>::CANCEL;
        let count = if cancel.is_some() || X::SIDE.is_some() {
            5
        } else {
            4
        };
        for _ in 0..count {
            if work.maint().remaining() == 0 {
                if active {
                    self.slot.activate();
                }
                return;
            }
            let step = self.phase;
            self.phase = if step + 1 == count { 0 } else { step + 1 };
            active = true;
            let state = &mut peers.state;
            match step {
                0 => state.flush(&mut peers.links, self.target(), work.reborrow(), driver),
                1 if count == 5 => {
                    if let Some(side) = X::SIDE {
                        state.side.poll::<true, _, _>(
                            side,
                            &mut state.liveness,
                            self.target(),
                            &mut peers.links,
                            work.reborrow(),
                            driver,
                        );
                    }
                    if let Some(cancel) = cancel {
                        opens::Phase::cancel(peers, cancel, work.reborrow());
                    }
                }
                index if index == count - 3 => {
                    if let Some(side) = X::SIDE {
                        state.side.poll::<false, _, _>(
                            side,
                            &mut state.liveness,
                            self.target(),
                            &mut peers.links,
                            work.reborrow(),
                            driver,
                        );
                    }
                    if self.retry_ready(driver.context()).is_ready() {
                        let dials = self.poll_dials(peers, work.reborrow(), driver.context());
                        peers.flush_recv(work.reborrow(), driver);
                        if dials.is_ready() {
                            let pool = &peers.links.pool;
                            if pool.slab.pending() != 0 || Runtime::is_ready(&pool.runtime) {
                                self.defer_retry(driver.driver_ref().clock().now());
                            } else {
                                self.reset_retry();
                            }
                        }
                    }
                }
                index if index == count - 2 => {
                    turn::poll(peers, self.target(), work.reborrow(), driver)
                }
                _ => peers
                    .links
                    .pool
                    .egress
                    .lanes
                    .pool
                    .credit
                    .maintain(driver.context().region_token(), work.reborrow().maint()),
            }
        }
    }

    fn poll_dials<'w, N, S, E, X, F>(
        &mut self,
        peers: &mut Peers<'w, 'd, ID, N, S, E, X, F>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Poll<()>
    where
        'd: 'w,
        ID: 'd,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
        N: app::Application<'w, 'd, E::Wire, ID>,
        S: attempt::Control<'d, E::Transport, ID>,
        X: Mode<'d, ID>,
        Peers<'w, 'd, ID, N, S, E, X, F>: opens::Phase<'d, ID>,
    {
        use opens::Step;
        let now = driver.driver_ref().clock().now();
        if !peers.state.shutdown.is_open() {
            return Poll::Ready(());
        }
        let target = self.target();
        let mut woke = self.backoff.poll(now, target.into()).is_ready();
        if !peers.state.controller.is_pending() && !woke {
            return Poll::Ready(());
        }
        for _ in 0..peers.links.primary.entries().get() {
            let Some(lease) = turn.reborrow().maint().lease() else {
                if woke {
                    self.backoff.arm(now.into(), target.into());
                }
                if woke || peers.state.controller.is_pending() {
                    target.wake();
                }
                return Poll::Pending;
            };
            let step = opens::Phase::poll(peers, self, now, driver);
            match step {
                Step::Continue => {
                    let () = lease.into_parts().1;
                    woke = false;
                }
                Step::Stop => {
                    let () = lease.into_parts().1;
                    break;
                }
                Step::Retry => {
                    let () = lease.into_parts().1;
                    self.defer_retry(now);
                    return Poll::Pending;
                }
                Step::Backoff(at) => {
                    let () = lease.into_parts().1;
                    self.backoff.arm(at, target.into());
                    break;
                }
                Step::Idle => break,
            }
        }
        Poll::Ready(())
    }
}
