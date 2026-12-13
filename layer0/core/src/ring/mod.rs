use o3::{
    buffer::storage::provided::native::{self, timer::Clock},
    mem::{quota, slot},
};
use std::time;

use dope_sys::{
    Errno,
    engine::{
        self, Port as _, Queue as _, admit,
        shutdown::{self, Cause},
    },
    io::{
        reactor::event::{Connect, Reclaimed, Report, fault, kind},
        request::Source,
        socket::Create,
    },
    kernel,
    memory::buffer,
    ring::cqe::{flags::Buffer, outcome::Returned},
    table::token::Codec,
};

use crate::{
    Backend, Pool, Reject, Reported, Ring, Stopped, Token, Update, Vacancy,
    driver::{
        Shared,
        life::{self, Lifecycle, native::Context},
        receive,
        result::poll::{self, fault::Observation},
        retained::{self, flight::Echo},
        route::{
            self,
            indices::{SlotIndex, SlotOverflow},
            table,
        },
        schedule::ready,
    },
    io::{
        event::net::accept,
        fd::handles,
        fs,
        socket::option::MAX_STREAM_OPTIONS,
        transfer::{Len, NonZero},
    },
};

mod parts;
pub(crate) mod retire;
pub(crate) mod sealed;
pub mod tuning;

type Table = tuning::Table<Echo, MAX_STREAM_OPTIONS>;
type Terminal<T> = (T, Result<(), Connect>);
type Pending<'d, N = ()> = native::raw::Pending<'d, Clock<(Pool, Shared), ready::Stored>, N>;
type Poll = <Backend as engine::raw::Native>::Poll;
type Subject = fault::Subject<route::Token, route::Control, fault::Echo<Echo>, SlotIndex>;
type Violation = fault::Violation<
    receive::Selection,
    fault::Echo<Echo>,
    Len,
    NonZero,
    Returned,
    SlotIndex,
    SlotOverflow,
    table::Capacity,
    handles::Retirement,
>;
type Decoded<T> = Result<Result<T, Errno>, Violation>;

#[derive(Clone, Copy)]
pub(crate) struct Host(());

pub(crate) struct Grant<V, K, A>(V, K, A);

impl<V, K, A> Grant<V, K, A> {
    pub(crate) fn retained(grant: retained::Granted<V, K, A>) -> Self {
        let (vacant, key, args) = grant.into_parts();
        Self(vacant, key, args)
    }
}

impl<A> Grant<(), (), A> {
    pub(crate) fn completed(proof: fs::Complete<A>) -> Self {
        Self((), (), proof.into_inner())
    }
}

impl<V, K, A> From<Grant<V, K, A>> for (V, K, A) {
    fn from(grant: Grant<V, K, A>) -> Self {
        (grant.0, grant.1, grant.2)
    }
}

impl admit::Host for Host {
    type Grant<V, K, A> = Grant<V, K, A>;
}

pub trait Spec {
    type Fault;
    type Reported;
    type Reject;
    type Unmap;
    type Poll;
}

impl Spec for Engine {
    type Fault = fault::Fault<Observation, Subject, Violation>;
    type Reported = Reclaimed<
        Self::Fault,
        poll::Cause,
        Self::Reject,
        route::Token,
        handles::PhysicalSlot,
        accept::Failure,
        fault::Echo<Echo>,
        Len,
        poll::Missing,
        handles::Reclaimed,
        Create,
    >;
    type Reject = (Echo, Reject);
    type Unmap = shutdown::Failure<<Backend as kernel::Source>::Unmap>;
    type Poll = Poll;
}

/// The registered ring keeps every pinned option value alive until teardown.
pub struct Engine {
    ring: Ring,
    tuning: Table,
    authority: admit::Authority<Host>,
    pub(crate) retired: Option<life::Failure>,
}

impl<H> engine::Install<handles::OwnedSlot, H> for Engine
where
    Ring: engine::Install<<Backend as engine::raw::Native>::Slot, H, Error = Update>,
{
    type Error = Update;

    fn install(&mut self, slot: handles::OwnedSlot, handle: H) -> Result<(), Self::Error> {
        self.ring
            .install(<Backend as Source<Context>>::target(slot.into()), handle)
    }
}

impl Engine {
    pub(crate) const fn authority(&self) -> admit::Authority<Host> {
        self.authority
    }

    fn split(&mut self) -> (&mut Ring, &mut Table, admit::Authority<Host>) {
        (&mut self.ring, &mut self.tuning, self.authority)
    }

    fn release<N>(&mut self, token: Pending<'_, N>) {
        let grant = Grant(&mut self.ring, (), Buffer(token.bid()));
        buffer::Release::release(self.authority.issue(grant));
    }

    pub(crate) fn try_admit(&mut self) -> Result<Vacancy<'_>, admit::Error<Reject>> {
        self.ring.submission().try_one()
    }

    pub(crate) fn try_cancel(
        &mut self,
        key: Echo,
        native: kind::Native,
        slot: Option<handles::PhysicalSlot>,
    ) -> Result<admit::Cancelled, admit::Error<Reject>> {
        use admit::Service as _;
        let vacant = self.ring.submission().try_one()?;
        if let Some(slot) = slot {
            let slot = <Backend as Source<Context>>::target(slot);
            if self.tuning.cancel_at(slot, key).is_break() {
                let control = tuning::target::<Token>(slot);
                vacant
                    .cancel::<true>(Token::tuning(control), Token::cancel_tune(control))
                    .map_err(admit::Error::Rejected)?;
                return Ok(admit::Cancelled::Submitted);
            }
        }
        vacant
            .cancel::<false>(Token::issued(key, native), Token::cancel_key(key))
            .map_err(admit::Error::Rejected)?;
        Ok(admit::Cancelled::Submitted)
    }

    pub(crate) fn try_stop(owner: slot::Occupied<'_, Self>, context: Pool) -> Result<(), Stopped> {
        let engine = owner.into_inner();
        <Backend as engine::raw::Native>::try_stop(engine.ring, context)
    }

    pub(crate) fn can_accept(&self) -> bool {
        self.ring.can_accept()
    }

    pub(crate) fn wait(
        &mut self,
        timeout: Option<time::Duration>,
        busy: bool,
        budget: &quota::Ledger<impl Sized>,
    ) -> Result<(), Poll> {
        let commit =
            busy || self.tuning.has_pending() || timeout.is_some_and(|span| span.is_zero());
        self.ring.enter_turn(timeout, commit, budget)
    }

    pub(crate) fn finish<'d, const STOP: bool, const RESUME: bool, R: Report<Event = Reported>>(
        life: &mut Lifecycle<'d, R>,
        _: shutdown::Mode<STOP, RESUME>,
    ) -> Result<(), Cause<poll::Cause>> {
        let mut loan = sealed::Loan::new(life);
        if STOP {
            loan.backend.tuning.cancel_all();
            loan.backend
                .ring
                .submit()
                .map_err(|cause| Cause::File(cause.into()))?;
            if let Err((first, rest)) = loan.backend.ring.cancel_all() {
                let cause = first.into();
                loan.report.report(Reclaimed::Reactor(cause));
                for other in rest.into_iter().flatten() {
                    loan.report.report(Reclaimed::Reactor(other.into()));
                }
                return Err(Cause::File(cause));
            }
            loan.drain::<RESUME, true>()?;
            if !loan.backend.tuning.is_quiescent() {
                return Err(Cause::Tuning);
            }
        }
        loan.finish::<STOP, RESUME>()
    }

    pub(crate) fn commit<R: Report<Event = Reported>>(
        life: &mut Lifecycle<'_, R>,
        retry: bool,
        budget: &quota::Ledger<impl Sized>,
    ) -> Result<bool, Poll> {
        let local = &mut life.local;
        let busy = retry || local.driver.has_deferred() || local.backend.tuning.has_pending();
        local.backend.ring.enter_turn(None, true, budget)?;
        Ok(busy || !local.backend.ring.submission().is_empty())
    }
}
