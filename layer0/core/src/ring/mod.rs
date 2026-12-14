use o3::{
    buffer::storage::provided::native::{self, timer::Clock},
    mem::quota,
};
use std::time;

use dope_sys::{
    Errno,
    engine::{
        self, Port as _, Queue as _, admit,
        shutdown::{self, Cause},
    },
    io::{
        reactor::{
            event::{Connect, Reclaimed, Report, fault, kind},
            submit::Slot,
        },
        socket::Create,
    },
    kernel,
    memory::buffer,
    ring::cqe::{flags::Buffer, outcome::Returned},
    table::token,
};

use crate::{
    Backend, Pool, Reject, Reported, Ring, Stopped, Token, Update, Vacancy,
    driver::{
        Shared,
        life::{self, Lifecycle, domain::Access, native::Context},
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

type Frame = token::Frame<Context>;
type Tune = token::Tune<SlotIndex>;
type Table = tuning::Table<Echo, MAX_STREAM_OPTIONS>;
type Terminal<T> = (T, Result<(), Connect>);
type Pending<'d, N = ()> = native::raw::Pending<'d, Clock<(Pool, Shared), ready::Stored>, N>;
type Poll = <Backend as engine::Native>::Poll;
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

impl native::raw::Dependent for Engine {
    type Access = Access;
    type Quiescent = life::Closed;
}

impl<H> engine::Install<handles::OwnedSlot, H> for Engine
where
    Ring: engine::Install<Slot, H, Error = Update>,
{
    type Error = Update;

    fn install(&mut self, slot: handles::OwnedSlot, handle: H) -> Result<(), Self::Error> {
        self.ring.install(
            Slot::from_le(handles::PhysicalSlot::from(slot).into()),
            handle,
        )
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
            let slot = SlotIndex::from(slot);
            if self.tuning.cancel_at(slot, key).is_break() {
                let control = Tune::new(slot);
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

    pub(crate) fn try_stop(self, context: Pool) -> Result<(), Stopped> {
        <Backend as engine::Native>::try_stop(self.ring, context)
    }

    pub(crate) fn can_accept(&self) -> bool {
        self.ring.can_accept()
    }

    pub(crate) fn enter<const WAIT: bool>(
        &mut self,
        timeout: Option<time::Duration>,
        busy: bool,
        budget: &quota::Ledger<impl Sized>,
    ) -> Result<bool, Poll> {
        let busy = busy || self.tuning.has_pending();
        let commit = !WAIT || busy || timeout == Some(time::Duration::ZERO);
        self.ring.enter_turn(timeout, commit, budget)?;
        Ok(!WAIT && (busy || !self.ring.submission().is_empty()))
    }

    pub(crate) fn finish<'d, const STOP: bool, const RESUME: bool, R: Report<Event = Reported>>(
        life: &mut Lifecycle<'d, R>,
        _: shutdown::Mode<STOP, RESUME>,
    ) -> Result<(), Cause<poll::Cause>> {
        if STOP {
            life.local.backend.tuning.cancel_all();
            life.local
                .backend
                .ring
                .submit()
                .map_err(|cause| Cause::File(cause.into()))?;
            if let Err((first, rest)) = life.local.backend.ring.cancel_all() {
                let cause = first.into();
                life.report.report(Reclaimed::Reactor(cause));
                for other in rest.into_iter().flatten() {
                    life.report.report(Reclaimed::Reactor(other.into()));
                }
                return Err(Cause::File(cause));
            }
            sealed::drain::<RESUME, true>(life)?;
            if !life.local.backend.tuning.is_quiescent() {
                return Err(Cause::Tuning);
            }
        }
        sealed::finish::<STOP, RESUME>(life)
    }
}
