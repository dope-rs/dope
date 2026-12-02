use crate::client::open as opening;
use crate::network::{
    connection::{self as native, event},
    wire::{self, open},
};
use crate::{
    app::env,
    client::{
        app,
        conn::engine::{liveness, ops::opens},
        deadline,
        side::mode::Mode,
    },
    timing,
};
use discover::{Access as _, Feedback as _};
use dope_core::driver::schedule::ready;
use dope_core::{
    driver::{
        self, result,
        route::{
            Identity, indices,
            table::{self, conn},
        },
        schedule::clock,
    },
    io::socket::option,
};
use o3::{
    base::cell::region,
    buffer::hold,
    depot::{arena::slab::key, capacity},
};
use sync::State as _;

use crate::{
    app::receive,
    client::{attempt, close},
    service::{self, discover, health, sync},
};

mod control;
mod dials;
mod members;
mod peer;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::service) enum Member {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(super) struct MemberKey(key::Handle<Member>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Target {
    member: MemberKey,
    health: health::Generation,
}

pub struct Pool<
    'd,
    ID: Identity,
    T: dope_net::Transport,
    R: sync::Policy,
    I = <T as dope_net::Transport>::Addr,
    const N: usize = 16,
    F: discover::Driver<'d> = (),
> where
    I: Eq,
{
    membership: members::Set<'d, I, T::Addr, R>,
    dials: dials::Dials<'d, ID, T>,
    options: option::Set,
    backoff: health::Backoff,
    pub(crate) feedback: F::Feedback,
    retirements: R::State,
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Contract<'d, ID>
    for Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    type Receipt = ();

    fn receipt(&self) {}
}

impl<'d, ID: Identity, T, R, I, const N: usize, F> Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    pub(crate) fn bind<D: discover::Driver<'d, Feedback = F::Feedback>>(
        self,
    ) -> Pool<'d, ID, T, R, I, N, D> {
        let Self {
            membership,
            dials,
            options,
            backoff,
            feedback,
            retirements,
        } = self;
        Pool {
            membership,
            dials,
            options,
            backoff,
            feedback,
            retirements,
        }
    }

    pub(crate) fn try_new(
        cap: conn::Capacity,
        retry: health::Backoff,
        opts: option::Set,
        feedback: F::Feedback,
    ) -> Result<Self, service::Error> {
        let () = service::Limit::<N>::BOUNDED;
        const {
            assert!(
                service::MAX_ENDPOINTS as u64 + dope_core::driver::route::SLOT_MASK
                    <= u32::MAX as u64
            );
        }
        let preserve = !R::AUTHORITATIVE;
        let retained = if preserve { cap.entries().raw() } else { 0 };
        let limit = capacity::Count::new(N as u32 + retained);
        let membership = members::Set::try_new(limit)?;
        let dials = dials::Dials::try_new(cap).map_err(service::Error::Allocation)?;
        Ok(Self {
            membership,
            dials,
            options: opts,
            backoff: retry,
            feedback,
            retirements: Default::default(),
        })
    }

    pub(crate) fn poll<'w, A, E, X>(
        &mut self,
        links: &mut liveness::Links<'w, 'd, ID, A, E>,
        liveness: &mut liveness::State<'d, ID, T::Prepared, X>,
        now: clock::Moment<'d>,
        target: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) -> service::Opening<'d, open::Error<'w, E::Wire>, ID>
    where
        'd: 'w,
        ID: 'd,
        A: app::Application<'w, 'd, E::Wire, ID>,
        A::Continuation: app::resume::Mode<'w, 'd, E::Wire, A, ID>,
        E: env::Spec<Transport = T>,
        E::Wire: wire::Spec + 'd,
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, T::Prepared>,
        F::Feedback: discover::Eligibility<'d, I>,
    {
        use dials::{Chain, Held, Queue, Ready, State};
        use service::Opening;
        if !self.feedback.is_enabled() {
            self.dials.refresh(false);
            return self.dials.terminal();
        }
        if <F::Feedback as discover::Eligibility<'d, I>>::WATCHED
            && let Queue::Deferred(held) = &self.dials.ready
            && let Some(update) =
                self.membership
                    .cancel_ineligible(held.target, &self.feedback, driver.state_token())
        {
            let dial = unsafe { held.chain.front.0.as_ref() };
            let back = held.chain.back;
            self.dials.ready = Queue::Open(Some(Chain {
                front: Ready(std::ptr::NonNull::from(dial)),
                back,
            }));
            if let members::Update::Exhausted = update {
                let key = attempt::Id::from_epoch(dial.slot, dial.generation.get());
                self.reject(key, opening::Exhaustion::Identity);
            }
        }
        let present = !self.membership.is_empty();
        let (dial, chain, member, plan) =
            match std::mem::replace(&mut self.dials.ready, Queue::EMPTY) {
                Queue::Open(None) => {
                    self.dials.needs_poll = false;
                    return Opening::Idle;
                }
                Queue::Rejected(cause) => {
                    self.dials.ready = Queue::Rejected(cause);
                    return self.dials.terminal();
                }
                Queue::Open(Some(chain)) => {
                    let (member, addr) =
                        match self
                            .membership
                            .choose(now, &self.feedback, driver.state_token())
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
                                self.reject(key, opening::Exhaustion::Identity);
                                return self.dials.terminal();
                            }
                        };
                    let plan = attempt::StreamTarget::new(addr, self.options);
                    let dial = unsafe { chain.front.0.as_ref() };
                    (dial, chain, member, plan)
                }
                Queue::Deferred(held) => {
                    let dial = unsafe { held.chain.front.0.as_ref() };
                    (dial, held.chain, held.target, held.plan)
                }
            };
        let key = attempt::Id::from_epoch(dial.slot, dial.generation.get());
        let liveness::Links {
            pool,
            outbound,
            addresses,
            primary,
        } = links;
        let native::pool::Connections {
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
            addresses,
            *primary,
            key,
            &plan,
            driver,
        ) {
            opening::Attempt::Submitted(mut staged) => {
                liveness.arm_after(
                    &staged.get_mut().control,
                    target,
                    deadline::Fixed::Connect,
                    now,
                    <E::Timing as timing::Policy>::CONNECT_DEADLINE,
                );
                drop(staged.publish());
                dial.state.set(State::Submitted(member));
                self.dials.active += 1;
                let next = dial.next.take().map(|front| Chain {
                    front,
                    back: chain.back,
                });
                self.dials.needs_poll = present && next.is_some();
                self.dials.ready = Queue::Open(next);
                Opening::Submitted
            }
            opening::Attempt::Deferred(cause) => {
                self.dials.ready = Queue::Deferred(Held {
                    chain,
                    target: member,
                    plan,
                });
                self.dials.needs_poll = present || !R::AUTHORITATIVE;
                Opening::Deferred(cause)
            }
            opening::Attempt::Failed(error) => {
                dial.next.set(None);
                self.membership.cancel(member);
                dial.state.set(State::Closed);
                match error.into_wire() {
                    Ok(cause) => {
                        self.dials.ready = Queue::Rejected(None);
                        self.dials.needs_poll = false;
                        Opening::Failed {
                            attempt: key,
                            error: opening::Failure::Wire(cause),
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

    pub(crate) fn try_sync(
        &mut self,
        set: service::Snapshot<service::Endpoint<I, T::Addr>, N>,
        cap: table::Capacity,
    ) -> Result<service::Change, service::Reconcile> {
        let change = self.membership.try_apply(set)?;
        if R::AUTHORITATIVE
            && let dials::Queue::Deferred(held) = &self.dials.ready
        {
            let update = self.membership.cancel(held.target);
            let dial = unsafe { held.chain.front.0.as_ref() };
            let back = held.chain.back;
            self.dials.ready = dials::Queue::Open(Some(dials::Chain {
                front: dials::Ready(std::ptr::NonNull::from(dial)),
                back,
            }));
            if let members::Update::Exhausted = update {
                let key = attempt::Id::from_epoch(dial.slot, dial.generation.get());
                self.reject(key, opening::Exhaustion::Identity);
            }
        }
        if change.retired != 0
            && let Some(scan) = self.retirements.scan()
        {
            scan.arm(cap);
        }
        self.refresh();
        Ok(change)
    }

    fn is_present(&self) -> bool {
        self.feedback.is_enabled()
            && (!self.membership.is_empty() || (!R::AUTHORITATIVE && self.dials.is_deferred()))
    }

    fn refresh(&mut self) {
        self.dials.refresh(self.is_present());
    }

    pub(crate) fn is_retiring(&self) -> bool {
        R::AUTHORITATIVE && self.retirements.is_pending()
    }

    pub(crate) fn next_retirement(&mut self) -> Option<indices::SlotIndex> {
        if !R::AUTHORITATIVE {
            return None;
        }
        self.retirements.next()
    }

    pub(crate) fn try_retain(&self, incoming: service::Revision) -> Result<(), service::Reconcile> {
        let current = self.membership.revision();
        if incoming != current {
            return Err(service::Reconcile::Stale { current, incoming });
        }
        Ok(())
    }

    pub(crate) fn is_current(&self, key: attempt::Id<'d, ID>) -> Option<bool> {
        let member = self.dials.active(key)?;
        Some(self.feedback.is_enabled() && self.membership.contains(member))
    }

    /// Retires one connection and returns the exact cause of member unavailability.
    /// `None` means a neutral cancellation or a health policy that left the member unchanged.
    fn retire(
        &mut self,
        key: attempt::Id<'d, ID>,
        reason: close::Reason,
        now: clock::Moment<'d>,
    ) -> Option<health::Cause> {
        use close::{Capacity, LocalOrigin, Reason};

        use crate::client::deadline;

        let present = self.is_present();
        let mut cause = None;
        let dial = unsafe { self.dials.get(key)?.as_ref() };
        let (dials::State::Submitted(target) | dials::State::Connected(target)) = dial.state.get()
        else {
            return None;
        };
        let update = 'update: {
            let next = match reason {
                Reason::Transport | Reason::Timeout(deadline::Kind::Send) => {
                    health::Cause::Transport
                }
                Reason::Timeout(deadline::Kind::Connect) => health::Cause::ConnectTimeout,
                Reason::Timeout(deadline::Kind::Inbound) => health::Cause::Idle,
                Reason::Protocol
                | Reason::Ingress(
                    receive::Failure::Contract | receive::Failure::Hold(hold::Error::Range(_)),
                ) => health::Cause::Protocol,
                Reason::Remote => health::Cause::Remote,
                Reason::Local(
                    LocalOrigin::ApiRequest
                    | LocalOrigin::SideComplete
                    | LocalOrigin::OperationCancelled
                    | LocalOrigin::Superseded
                    | LocalOrigin::ScheduledRotation
                    | LocalOrigin::RuntimeShutdown
                    | LocalOrigin::ResourceFailure,
                )
                | Reason::Capacity(
                    Capacity::IngressStaging
                    | Capacity::IngressRetention
                    | Capacity::Transport
                    | Capacity::IdentityExhausted,
                )
                | Reason::EndpointRetired
                | Reason::Timeout(deadline::Kind::Lifetime)
                | Reason::Receive(_)
                | Reason::Ingress(_)
                | Reason::Egress(_) => break 'update self.membership.cancel(target),
            };
            let update = self.membership.fail(target, &mut self.backoff, now);
            if let members::Update::Applied = update {
                cause = Some(next);
            }
            update
        };
        self.dials.active -= 1;
        self.dials.requeue(dial, present);
        if let members::Update::Exhausted = update {
            self.reject(key, opening::Exhaustion::Identity);
        }
        cause
    }

    /// Applies one failed connection attempt to its member, returning the exact
    /// health update the membership recorded; `None` reports a lane that had no
    /// active attempt left to update.
    fn failed(
        &mut self,
        key: attempt::Id<'d, ID>,
        cause: event::ConnectError,
        now: clock::Moment<'d>,
    ) -> Option<members::Update> {
        if let event::ConnectError::Admission(error) = cause
            && error.cause() == result::SubmitCause::IdentityExhausted
        {
            return self.exhaust(key, opening::Exhaustion::Submission(error));
        }
        let present = self.is_present();
        let dial = unsafe { self.dials.get(key)?.as_ref() };
        let (dials::State::Submitted(target) | dials::State::Connected(target)) = dial.state.get()
        else {
            return None;
        };
        let update = self.membership.fail(target, &mut self.backoff, now);
        self.dials.active -= 1;
        self.dials.requeue(dial, present);
        Some(update)
    }

    fn exhaust(
        &mut self,
        key: attempt::Id<'d, ID>,
        cause: opening::Exhaustion,
    ) -> Option<members::Update> {
        let target = self.dials.close(key)?;
        self.membership.cancel(target);
        self.reject(key, cause);
        Some(members::Update::Applied)
    }

    fn reject(&mut self, key: attempt::Id<'d, ID>, cause: opening::Exhaustion) {
        if !matches!(self.dials.ready, dials::Queue::Rejected(_))
            && let dials::Queue::Deferred(held) = std::mem::replace(
                &mut self.dials.ready,
                dials::Queue::Rejected(Some((key, cause))),
            )
        {
            self.membership.cancel(held.target);
        }
        self.dials.refresh(false);
    }

    pub(crate) fn disconnect(
        &mut self,
        key: attempt::Id<'d, ID>,
        reason: close::Reason,
        now: clock::Moment<'d>,
    ) where
        F::Feedback: discover::Feedback,
    {
        if let Some(cause) = self.retire(key, reason, now)
            && let Some(target) = self.feedback.cause_mut()
        {
            *target = Some(cause);
        }
    }

    pub(crate) fn fail(
        &mut self,
        key: attempt::Id<'d, ID>,
        cause: event::ConnectError,
        now: clock::Moment<'d>,
    ) where
        F::Feedback: discover::Feedback,
    {
        if let Some(members::Update::Applied) = self.failed(key, cause, now)
            && let Some(target) = self.feedback.cause_mut()
        {
            *target = Some(health::Cause::Connect(cause));
        }
    }
}

impl<'d, ID: Identity, T, R, I, const N: usize, D> Pool<'d, ID, T, R, I, N, discover::Watched<D>>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    D: discover::Demand<'d, Endpoint = I>,
{
    pub(crate) fn is_stale(&self, token: &region::Token<region::Identity<'d, 1>>) -> bool {
        let source = self.feedback.source();
        self.feedback.is_enabled() != source.is_needed(token)
            || self.membership.is_stale(source, token)
    }

    pub(crate) fn set_demand(
        &mut self,
        token: &region::Token<region::Identity<'d, 1>>,
        cap: table::Capacity,
    ) {
        let enabled = self.feedback.source().is_needed(token);
        let disabled = self.feedback.is_enabled() && !enabled;
        self.feedback.set(enabled);
        let source = self.feedback.source();
        let withdrawn = self.membership.set_demand(source, token);
        if (disabled || withdrawn)
            && let Some(scan) = self.retirements.scan()
        {
            scan.arm(cap);
        }
        self.refresh();
    }

    pub(crate) fn is_retired_at(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        let Some(member) = self.dials.active(key) else {
            return false;
        };
        let retained = self.membership.is_retained(member, &self.feedback, token);
        if retained && !self.feedback.is_enabled() {
            self.feedback.set(true);
            self.dials.resume_active();
        }
        !retained
    }
}
