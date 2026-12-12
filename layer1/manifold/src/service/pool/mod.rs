use std::convert;

use dope_core::{
    driver::{
        self, result,
        route::{
            self, Identity,
            table::{self, conn::Capacity},
        },
        schedule::{clock, ready},
    },
    io::socket::{self, option},
};
use o3::{
    base::cell::region,
    buffer::hold,
    depot::{arena::slab::key, capacity},
};

use crate::{
    app::{env, receive},
    client::{
        app::{self, connect},
        attempt::{self, mode},
        close,
        conn::{self, Activation, Lifetime, engine::liveness, open},
        deadline,
        side::mode::Mode,
    },
    network::{
        conn::{event, pool, slot::types},
        wire::{self, open::Error},
    },
    service::{self, discover, health, sync},
};
use dials::sealed::requeue;
use discover::{Access as _, Feedback as _};
use sync::State as _;

mod dialer;
mod dials;
mod members;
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
    dialer: dialer::Dialer<'d, ID, T, R, I>,
    pub(crate) feedback: F::Feedback,
    pub(crate) retirements: R::State,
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
        Pool {
            dialer: self.dialer,
            feedback: self.feedback,
            retirements: self.retirements,
        }
    }

    pub(crate) fn try_new(
        cap: Capacity,
        retry: health::Backoff,
        opts: option::Set,
        feedback: F::Feedback,
    ) -> Result<Self, service::Error> {
        let () = service::Limit::<N>::BOUNDED;
        const {
            assert!(service::MAX_ENDPOINTS as u64 + route::SLOT_MASK <= u32::MAX as u64);
        }
        let preserve = !<R::State>::AUTHORITATIVE;
        let retained = if preserve { cap.entries().raw() } else { 0 };
        let limit = capacity::Count::new(N as u32 + retained);
        let members = members::Set::try_new(limit)?;
        let dials = dials::Dials::try_new(cap).map_err(service::Error::Allocation)?;
        Ok(Self {
            dialer: dialer::Dialer {
                members,
                dials,
                options: opts,
                backoff: retry,
            },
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
    ) -> service::Opening<'d, Error<'w, E::Wire>, ID>
    where
        'd: 'w,
        ID: 'd,
        A: app::Application<'w, 'd, E::Wire, ID>,
        E: env::Spec<Transport = T>,
        E::Wire: wire::Spec + 'd,
        X: Mode<'d, ID> + liveness::Schedule<'d, ID, T::Prepared>,
        F::Feedback: discover::Eligibility<'d, I>,
    {
        let dialer = &mut self.dialer;
        let feedback = &self.feedback;
        if !feedback.is_enabled() {
            dialer.dials.refresh(false);
            return dialer.dials.terminal();
        }
        if <F::Feedback as discover::Eligibility<'d, I>>::WATCHED
            && let dials::Queue::Deferred(held) = &dialer.dials.ready
            && let Some(update) =
                dialer
                    .members
                    .reconcile(held.target, feedback, driver.state_token())
        {
            dialer.dials.ready = held.released(update);
        }
        dialer.poll(links, liveness, now, target, driver, feedback)
    }

    pub(crate) fn try_sync<const UNIQUE: bool>(
        &mut self,
        set: &mut service::Published<I, T::Addr, N, UNIQUE>,
        cap: table::Capacity,
    ) -> Result<service::Change, service::Reconcile> {
        let change = self
            .dialer
            .members
            .try_apply(set)
            .inspect_err(|_cause| drop(set.0.endpoints.drain()))?;
        if <R::State>::AUTHORITATIVE
            && let dials::Queue::Deferred(held) = &self.dialer.dials.ready
        {
            self.dialer.dials.ready = held.released(self.dialer.members.cancel(held.target));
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
            && (!self.dialer.members.is_empty()
                || (!<R::State>::AUTHORITATIVE && self.dialer.dials.is_deferred()))
    }

    fn refresh(&mut self) {
        self.dialer.dials.refresh(self.is_present());
    }

    pub(crate) fn try_retain(&self, incoming: service::Revision) -> Result<(), service::Reconcile> {
        let current = self.dialer.members.revision();
        if incoming != current {
            return Err(service::Reconcile::Stale { current, incoming });
        }
        Ok(())
    }

    pub(crate) fn current(&self, key: attempt::Id<'d, ID>) -> Option<bool> {
        let member = self.dialer.dials.active(key)?;
        Some(self.feedback.is_enabled() && self.dialer.members.contains(member))
    }

    pub(crate) fn disconnect(
        &mut self,
        key: attempt::Id<'d, ID>,
        reason: close::Reason,
        now: clock::Moment<'d>,
    ) where
        F::Feedback: discover::Feedback,
    {
        use close::Reason;

        let present = self.is_present();
        let mut cause = None;
        let Some((target, dial)) = self.dialer.dials.retiring(key) else {
            return;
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
                Reason::Local(_)
                | Reason::Capacity(_)
                | Reason::EndpointRetired
                | Reason::Timeout(deadline::Kind::Lifetime)
                | Reason::Receive(_)
                | Reason::Ingress(_)
                | Reason::Egress(_) => break 'update self.dialer.members.cancel(target),
            };
            let update = self
                .dialer
                .members
                .fail(target, &mut self.dialer.backoff, now);
            if let members::Update::Applied = update {
                cause = Some(next);
            }
            update
        };
        requeue(dial, present);
        if let members::Update::Exhausted = update {
            self.dialer.reject(key, open::Exhaustion::Identity);
        }
        if let Some(cause) = cause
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
        let update = if let event::ConnectError::Admission(error) = cause
            && error.cause() == result::SubmitCause::IdentityExhausted
        {
            let Some(update) = self
                .dialer
                .exhaust(key, open::Exhaustion::Submission(error))
            else {
                return;
            };
            update
        } else {
            let present = self.is_present();
            let Some((target, dial)) = self.dialer.dials.retiring(key) else {
                return;
            };
            let update = self
                .dialer
                .members
                .fail(target, &mut self.dialer.backoff, now);
            requeue(dial, present);
            update
        };
        if let members::Update::Applied = update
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
            || self.dialer.members.is_stale(source, token)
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
        let scan = self.dialer.members.set_demand(source, token);
        if (disabled || scan.is_break())
            && let Some(scan) = self.retirements.scan()
        {
            scan.arm(cap);
        }
        self.refresh();
    }

    pub(crate) fn is_retired(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> bool {
        let Some(member) = self.dialer.dials.active(key) else {
            return false;
        };
        let retained = self
            .dialer
            .members
            .is_retained(member, &self.feedback, token);
        if retained && !self.feedback.is_enabled() {
            self.feedback.set(true);
            self.dialer.dials.resume();
        }
        !retained
    }
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Control<'d, T, ID>
    for Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    type Mode = mode::Service;
    type Discovery = F;
    const WAKE_ON_INSTALL: bool = <F::Feedback as discover::Access>::WAKE_ON_INSTALL;
    type Error = convert::Infallible;

    fn capacity(&self) -> capacity::Count {
        self.dialer.dials.capacity()
    }

    fn is_pending(&self) -> bool {
        self.dialer.dials.needs_poll
    }
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Retire<'d, T, ID>
    for Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
{
    fn rejected(
        &mut self,
        key: attempt::Id<'d, ID>,
        error: result::SubmitError,
    ) -> result::SubmitError {
        if error.cause() == result::SubmitCause::IdentityExhausted
            && self.dialer.dials.active(key).is_some()
        {
            self.dialer.reject(key, open::Exhaustion::Submission(error));
        }
        error
    }

    fn kill(
        &mut self,
        key: attempt::Id<'d, ID>,
        cause: Option<open::Exhaustion>,
    ) -> Result<(), Self::Error> {
        if let Some(cause) = cause {
            let _ = self.dialer.exhaust(key, cause);
        } else {
            let update = self
                .dialer
                .dials
                .close(key)
                .map(|target| self.dialer.members.cancel(target));
            if let Some(members::Update::Exhausted) = update {
                self.dialer.reject(key, open::Exhaustion::Identity);
            } else {
                self.refresh();
            }
        }
        Ok(())
    }
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Connected<'d, T, ID, connect::Full>
    for Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Eligibility<'d, I>,
{
    type Target = ();

    fn connected(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<attempt::Connection, Self::Error> {
        Ok(match self.dialer.attached(key, token, &self.feedback) {
            attempt::Connection::Applied(_) => attempt::Connection::Applied(()),
            attempt::Connection::Stale => attempt::Connection::Stale,
            attempt::Connection::Disabled => attempt::Connection::Disabled,
            attempt::Connection::Retired => attempt::Connection::Retired,
            attempt::Connection::Exhausted => attempt::Connection::Exhausted,
        })
    }

    fn activation<'source, 'w, W>(
        &'source self,
        key: attempt::Id<'d, ID>,
        (): (),
        control: &types::Control<'w, 'd, ID, W>,
        addrs: &'source pool::raw::AddressTable<'d, ID, T::Prepared>,
        lifetime: Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Activation<'source, 'd, ID, Self::Receipt>
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w,
    {
        Activation::new(
            attempt::Issue::reported(self, key),
            socket::Prepared::view(addrs.prepared(control)),
            lifetime,
            ready,
        )
    }
}

impl<'d, T, R, I, const N: usize, F, ID: Identity> attempt::Connected<'d, T, ID, connect::Peer>
    for Pool<'d, ID, T, R, I, N, F>
where
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq + Copy,
    F: discover::Driver<'d>,
    F::Feedback: discover::Eligibility<'d, I>,
{
    type Target = I;

    fn connected(
        &mut self,
        key: attempt::Id<'d, ID>,
        token: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<attempt::Connection<Self::Target>, Self::Error> {
        Ok(match self.dialer.attached(key, token, &self.feedback) {
            attempt::Connection::Applied(peer) => attempt::Connection::Applied(*peer),
            attempt::Connection::Stale => attempt::Connection::Stale,
            attempt::Connection::Disabled => attempt::Connection::Disabled,
            attempt::Connection::Retired => attempt::Connection::Retired,
            attempt::Connection::Exhausted => attempt::Connection::Exhausted,
        })
    }

    fn activation<'source, 'w, W>(
        &'source self,
        _: attempt::Id<'d, ID>,
        target: Self::Target,
        _: &types::Control<'w, 'd, ID, W>,
        _: &'source pool::raw::AddressTable<'d, ID, T::Prepared>,
        lifetime: Lifetime<'d, ID>,
        ready: ready::Target<'d>,
    ) -> (I, conn::Id<'d, ID>, ready::Target<'d>)
    where
        'd: 'w,
        ID: 'w,
        W: wire::Spec + 'w,
    {
        (target, lifetime.connection(), ready)
    }
}
