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
        conn::{
            engine::{liveness, ops::opens},
            open,
        },
        deadline,
        side::mode::Mode,
    },
    network::{
        conn::pool::Connections,
        wire::{self, open::Error},
    },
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
    pub(super) fn poll<'w, A, E, X>(
        &mut self,
        links: &mut liveness::Links<'w, 'd, ID, A, E>,
        liveness: &mut liveness::State<'d, ID, T::Prepared, X>,
        now: clock::Moment<'d>,
        target: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
        feedback: &impl discover::Eligibility<'d, I>,
    ) -> service::Opening<'d, Error<'w, E::Wire>, ID>
    where
        'd: 'w,
        ID: 'd,
        A: app::Application<'w, 'd, E::Wire, ID>,
        E: env::Spec<Transport = T>,
        E::Wire: wire::Spec + 'd,
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, T::Prepared>,
    {
        use dials::{Chain, Held, Queue, State};
        use service::Opening;
        let present = !self.members.is_empty();
        let held = match mem::replace(&mut self.dials.ready, Queue::EMPTY) {
            Queue::Open(None) => {
                self.dials.needs_poll = false;
                return Opening::Idle;
            }
            Queue::Rejected(cause) => {
                self.dials.ready = Queue::Rejected(cause);
                return self.dials.terminal();
            }
            Queue::Open(Some(chain)) => {
                let (member, addr) = match self.members.choose(now, feedback, driver.state_token())
                {
                    members::Selection::Ready { target, addr } => (target, addr),
                    members::Selection::Idle => {
                        self.dials.ready = Queue::Open(Some(chain));
                        self.dials.needs_poll = false;
                        return Opening::Idle;
                    }
                    members::Selection::Backoff(at) => {
                        self.dials.ready = Queue::Open(Some(chain));
                        self.dials.needs_poll = false;
                        return Opening::Backoff(at);
                    }
                    members::Selection::Exhausted => {
                        let dial = unsafe { chain.front.0.as_ref() };
                        let key = attempt::Id::from_epoch(dial.slot, dial.generation.get());
                        self.reject(key, open::Exhaustion::Identity);
                        return self.dials.terminal();
                    }
                };
                Held {
                    chain,
                    target: member,
                    plan: attempt::StreamTarget::new(addr, self.options),
                }
            }
            Queue::Deferred(held) => held,
        };
        let dial = unsafe { held.chain.front.0.as_ref() };
        let key = attempt::Id::from_epoch(dial.slot, dial.generation.get());
        let liveness::Links {
            pool,
            outbound,
            addresses: addrs,
            primary,
        } = links;
        let Connections {
            keys,
            flights,
            slab,
            runtime,
            pending,
            ..
        } = &mut **pool;
        match opens::stage::<ID, A, T, E::Wire>(
            &mut slab.slab,
            **keys,
            flights,
            runtime,
            pending,
            outbound,
            addrs,
            *primary,
            key,
            &held.plan,
            driver,
        ) {
            open::Attempt::Submitted(mut staged) => {
                liveness.arm_after(
                    &staged.get_mut().control,
                    target,
                    deadline::Fixed::Connect,
                    now,
                    <E::Timing as timing::Policy>::CONNECT_DEADLINE,
                );
                drop(staged.publish());
                dial.state.set(State::Submitted(held.target));
                self.dials.active += 1;
                let next = dial.next.take().map(|front| Chain {
                    front,
                    back: held.chain.back,
                });
                self.dials.needs_poll = present && next.is_some();
                self.dials.ready = Queue::Open(next);
                Opening::Submitted
            }
            open::Attempt::Deferred(cause) => {
                self.dials.ready = Queue::Deferred(held);
                self.dials.needs_poll = present || !<R::State>::AUTHORITATIVE;
                Opening::Deferred(cause)
            }
            open::Attempt::Failed(error) => {
                dial.next.set(None);
                self.members.cancel(held.target);
                dial.state.set(State::Closed);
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
                        self.reject(key, cause);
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
