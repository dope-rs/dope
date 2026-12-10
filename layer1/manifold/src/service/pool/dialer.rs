use std::mem;

use dope_core::{
    driver::{
        self,
        route::Identity,
        schedule::{clock, ready},
    },
    io::socket::option,
};
use o3::base::cell::region;

use crate::{
    app::env,
    client::{
        app, attempt,
        conn::{engine::liveness, open},
        deadline,
        side::mode::Mode,
    },
    network::wire::{self, open::Error},
    service::{
        self, discover, health,
        pool::{dials, members},
        sync,
    },
    timing,
};
use sync::State as _;

pub(super) struct Dialer<'d, ID: Identity, T: dope_net::Transport, R: sync::Policy, I> {
    pub(super) members: members::Set<'d, I, T::Addr, R>,
    pub(super) dials: dials::Dials<'d, ID, T>,
    pub(super) options: option::Set,
    pub(super) backoff: health::Backoff,
}

impl<'d, ID: Identity, T: dope_net::Transport, R: sync::Policy, I> Dialer<'d, ID, T, R, I> {
    pub(super) fn poll<'w, A, E, X, F>(
        &mut self,
        links: &mut liveness::Links<'w, 'd, ID, A, E>,
        liveness: &mut liveness::State<'d, ID, T::Prepared, X>,
        now: clock::Moment<'d>,
        target: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
        feedback: &F,
    ) -> service::Opening<'d, Error<'w, E::Wire>, ID>
    where
        'd: 'w,
        ID: 'd,
        A: app::Application<'w, 'd, E::Wire, ID>,
        E: env::Spec<Transport = T>,
        E::Wire: wire::Spec + 'd,
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, T::Prepared>,
        F: discover::Eligibility<'d, I>,
    {
        use dials::{Held, Queue, sealed};
        use service::Opening;
        let present = !self.members.is_empty();
        let Some((dial, deferred)) = sealed::front(&mut self.dials) else {
            self.dials.needs_poll = false;
            return self.dials.terminal();
        };
        let chain = dial.chain;
        let key = chain.first();
        let fresh;
        let (member, plan) = match deferred {
            Some(held) => (held.target, &held.plan),
            None => {
                let members = &mut self.members;
                if members
                    .queue
                    .try_promote(&mut members.records, now)
                    .is_err()
                {
                    self.reject(key, open::Exhaustion::Identity);
                    return self.dials.terminal();
                }
                let limit = if F::WATCHED { members.desired } else { 1 };
                let (member, addr) = 'select: {
                    for _ in 0..limit {
                        let Some(turn) = members.records.turn() else {
                            break;
                        };
                        if let Some(selected) = members::Set::<I, T::Addr, R>::choose(
                            turn,
                            feedback,
                            driver.state_token(),
                        ) {
                            break 'select selected;
                        }
                    }
                    self.dials.needs_poll = false;
                    return members
                        .queue
                        .retry_at()
                        .map_or(Opening::Idle, Opening::Backoff);
                };
                fresh = attempt::StreamTarget::new(addr, self.options);
                (member, &fresh)
            }
        };
        match links.open(key, plan, driver) {
            open::Attempt::Submitted(slot) => {
                liveness.arm_after(
                    &slot.control,
                    target,
                    deadline::Fixed::Connect,
                    now,
                    <E::Timing as timing::Policy>::CONNECT_DEADLINE,
                );
                let next = sealed::submit(dial, member);
                self.dials.active += 1;
                self.dials.needs_poll = present && next.is_some();
                self.dials.ready = Queue::Open(next);
                Opening::Submitted
            }
            open::Attempt::Deferred(cause) => {
                if deferred.is_none() {
                    self.dials.ready = Queue::Deferred(Held {
                        chain,
                        target: member,
                        plan: attempt::StreamTarget {
                            peer: plan.peer,
                            options: plan.options,
                        },
                    });
                }
                self.dials.needs_poll = present || !<R::State>::AUTHORITATIVE;
                Opening::Deferred(cause)
            }
            open::Attempt::Failed(error) => {
                self.members.cancel(member);
                match error.into_wire() {
                    Ok(cause) => {
                        self.dials.ready = Queue::Rejected(None);
                        self.dials.needs_poll = false;
                        Opening::Failed {
                            attempt: key,
                            error: open::Failure::Wire(cause),
                        }
                    }
                    Err(cause) => {
                        self.dials.ready = Queue::Rejected(Some((key, cause)));
                        self.dials.terminal()
                    }
                }
            }
        }
    }

    pub(super) fn exhaust(
        &mut self,
        key: attempt::Id<'d, ID>,
        cause: open::Exhaustion,
    ) -> Option<members::Update> {
        let target = self.dials.close(key)?;
        self.members.cancel(target);
        self.reject(key, cause);
        Some(members::Update::Applied)
    }

    pub(super) fn reject(&mut self, key: attempt::Id<'d, ID>, cause: open::Exhaustion) {
        if !matches!(self.dials.ready, dials::Queue::Rejected(_))
            && let dials::Queue::Deferred(held) = mem::replace(
                &mut self.dials.ready,
                dials::Queue::Rejected(Some((key, cause))),
            )
        {
            self.members.cancel(held.target);
        }
        self.dials.refresh(false);
    }

    pub(super) fn attached<F: discover::Eligibility<'d, I>>(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
        feedback: &F,
    ) -> attempt::Connection<&I> {
        let Some(connect) = self.dials.connection(key) else {
            return attempt::Connection::Stale;
        };
        let members::Set {
            records,
            queue,
            desired,
            ..
        } = &mut self.members;
        let result =
            members::Set::<I, T::Addr, R>::recover(records, queue, connect, feedback, token);
        if let attempt::Connection::Applied(_) = result {
            let present = feedback.is_enabled()
                && (*desired != 0 || (!R::State::AUTHORITATIVE && self.dials.is_deferred()));
            self.dials.refresh(present);
        }
        result
    }
}
