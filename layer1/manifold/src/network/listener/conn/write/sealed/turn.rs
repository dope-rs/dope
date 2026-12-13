use crate::network::{
    conn::{
        egress::{Reject, reserve::error::Full},
        slot::transmit::direct,
    },
    listener::{
        self,
        conn::{
            Ctx,
            write::{Deferred, error::Admission},
        },
        writer::flow,
    },
};
use dope_core::driver;
use o3::base::cell::region;
use std::ops::ControlFlow;
use std::{mem::MaybeUninit, task};

use dope_core::driver::schedule::app;
use o3::{
    base::{Either, num::bounded},
    buffer::{resident::bound, write},
    depot::arena::{linked::row::Reservation as _, pool::recycle},
    mem::{self, lease, slot},
};

use crate::network::listener::conn::write::sealed::{Place, place};
use crate::network::{
    conn::{egress::reserve, setup::Native as _},
    listener::{
        conn::{
            Spec,
            deadline::Kind,
            write::{Context, End, HEADER_CAPACITY},
        },
        writer::memory::DirectSlot,
    },
};

type Capacity = reserve::Capacity<HEADER_CAPACITY>;
type Reservation<'turn, 'a, 'd, X, G, Q> = Place<
    'd,
    <X as Spec<'d>>::Id,
    <G as bound::Bound>::Finite,
    super::Held<'a, 'd, X>,
    <Q as reserve::Slots>::Slots<'turn, 'd, super::Payload<'d, X>, (), super::Mode<'d, X>>,
>;

pub struct Turn<
    'turn,
    'a,
    'w,
    'd: 'a + 'w + 'turn,
    X: Spec<'d>,
    G: bound::Bound = super::Limit<'d, X>,
    const LAZY: bool = false,
    Q: reserve::Geometry<HEADER_CAPACITY> = Capacity,
> {
    pub(super) claim: mem::Lease<Claim<'turn, 'a, 'w, 'd, X, G, Q>, lease::Open>,
}

pub(super) struct Claim<
    'turn,
    'a,
    'w,
    'd: 'a + 'w + 'turn,
    X: Spec<'d>,
    G: bound::Bound,
    Q: reserve::Geometry<HEADER_CAPACITY> = Capacity,
> {
    pub(super) context: Context<'turn, 'a, 'w, 'd, X>,
    pub(super) reservation: Reservation<'turn, 'a, 'd, X, G, Q>,
}

trait Settlement<C: mem::Return> {
    fn open(self) -> (C, C::Item, End);
}

impl<C: mem::Return> Settlement<C> for (C, C::Item) {
    fn open(self) -> (C, C::Item, End) {
        (self.0, self.1, End::Open)
    }
}

impl<
    'turn,
    'a,
    'w,
    'd,
    X: Spec<'d>,
    G: bound::Bound,
    Q: reserve::Geometry<HEADER_CAPACITY>,
    const LAZY: bool,
> Settlement<Claim<'turn, 'a, 'w, 'd, X, G, Q>>
    for (
        slot::Occupied<'_, Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>>,
        End,
    )
{
    fn open(
        self,
    ) -> (
        Claim<'turn, 'a, 'w, 'd, X, G, Q>,
        app::Lease<'turn, 'd>,
        End,
    ) {
        let (claim, work) = self.0.into_inner().claim.into_parts();
        (claim, work, self.1)
    }
}

impl<'turn, 'd, X: Spec<'d>, G: bound::Bound, Q: reserve::Geometry<HEADER_CAPACITY>> mem::Return
    for Claim<'turn, '_, '_, 'd, X, G, Q>
{
    type Item = app::Lease<'turn, 'd>;

    fn return_item(self, work: Self::Item) {
        drop(Self::settle::<false>((self, work)));
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, Q: reserve::Geometry<HEADER_CAPACITY>>
    Claim<'turn, 'a, 'w, 'd, X, G, Q>
{
    fn settle<const FLUSH: bool>(output: impl Settlement<Self>) -> Option<app::Lease<'turn, 'd>> {
        let (claim, mut work, end) = output.open();
        let mut context = claim.context;
        match claim.reservation {
            Place::Direct(held) => {
                context
                    .queue
                    .row
                    .account()
                    .cancel(context.driver.region_token());
                let (selected, empty) = held.home.take();
                if let Either::Right(home) = selected {
                    let mut slot = DirectSlot(home);
                    if FLUSH {
                        (slot, work) = slot.prefix(&mut context, work, end).err()?;
                    }
                    if let Some(restored) =
                        context.writes.release(slot, context.driver.state_token())
                    {
                        empty.insert(restored);
                    }
                } else {
                    empty.insert(selected);
                }
                let source = &mut *context.source;
                context.schedule.cancel(source, Kind::Send);
                end.apply(source);
            }
            Place::Queued(_, header, slots, pending) => {
                let (token, state) = context.driver.regions_mut();
                if FLUSH && let Some(len) = context.writes.headers.view(&header).written().nonzero()
                {
                    let first = slots.prefix(token);
                    place::queue_prefix(token, first, header, len);
                    context.commit(work, end, ControlFlow::Continue(()));
                    return None;
                }
                context.writes.headers.wake(header, state);
                slots.rollback(token);
                end.apply(context.source);
                super::cancel_idle(&mut context, pending);
            }
        }
        Some(work)
    }
}

impl<
    'turn,
    'a,
    'w,
    'd,
    X: Spec<'d>,
    G: bound::Bound,
    Q: reserve::Geometry<HEADER_CAPACITY>,
    const LAZY: bool,
> Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>
{
    pub fn finish_wake(output: slot::Occupied<'_, Self>, end: End) {
        let target = output.claim.sink().context.source.0.wake_target();
        drop(Self::finish(output, end));
        target.wake();
    }

    pub fn finish(output: slot::Occupied<'_, Self>, end: End) -> Option<app::Lease<'turn, 'd>> {
        Claim::settle::<true>((output, end))
    }

    pub fn discard(output: slot::Occupied<'_, Self>, end: End) {
        drop(Claim::settle::<false>((output, end)));
    }

    pub fn written(&self) -> bounded::raw::U32<0, { HEADER_CAPACITY as u32 }> {
        let claim = self.claim.sink();
        match &claim.reservation {
            Place::Direct(slot) => match slot.home.get() {
                Either::Left(_) => bounded::raw::U32::exact::<0>(),
                Either::Right(home) => home.view(&claim.context.writes.direct).0.written(),
            },
            Place::Queued(_, header, ..) => claim.context.writes.headers.view(header).written(),
        }
    }

    pub fn truncate(&mut self, len: usize) {
        let claim = self.claim.parts_mut().0;
        match &mut claim.reservation {
            Place::Direct(slot) => {
                if let Either::Right(home) = slot.home.get_mut() {
                    home.pin(&mut claim.context.writes.direct).0.truncate(len);
                }
            }
            Place::Queued(_, header, ..) => {
                claim.context.writes.headers.get_mut(header).truncate(len)
            }
        }
    }

    pub fn header(&mut self) -> write::raw::Slice<'_, &mut usize> {
        let claim = self.claim.parts_mut().0;
        match &mut claim.reservation {
            Place::Direct(selected) => {
                let (storage, fresh) = recycle::Ticket::bind_mut(
                    selected.home.get_mut(),
                    &mut claim.context.writes.direct,
                );
                let header = &mut storage.get_mut().0;
                if fresh {
                    header.truncate(0);
                }
                header.writer()
            }
            Place::Queued(_, header, ..) => claim.context.writes.headers.get_mut(header).writer(),
        }
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, const LAZY: bool>
    Turn<'turn, 'a, 'w, 'd, X, G, LAZY>
{
    pub fn stage<'out>(
        output: slot::Occupied<'out, Self>,
        body: impl Into<X::Body>,
    ) -> super::Staged<'out, 'turn, 'a, 'w, 'd, X, G, LAZY> {
        super::Staged::new(output, body)
    }
}

impl<'turn, 'a, 'w, 'd, X, G, Q> Turn<'turn, 'a, 'w, 'd, X, G, false, Q>
where
    X: Spec<'d>,
    Q: reserve::Geometry<HEADER_CAPACITY, Limit<super::Limit<'d, X>> = G>
        + for<'mode> TryFrom<&'mode listener::Reserve<X::Mode>>,
    G: bound::Bound,
{
    pub fn try_admit<'out, const LAZY: bool>(
        context: &'a mut Ctx<'turn, 'w, 'd, X>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>>,
    ) -> Result<slot::Occupied<'out, Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>>, Admission> {
        let Some(work) = context.work.lease() else {
            context.egress.native.source.0.wake_target().wake();
            return Err(Admission::Deferred(Deferred::Turn));
        };
        let schedule = context.schedule.as_deref_mut().ok_or(Admission::Closed)?;
        let (mut context, homes) = Context::split(&mut context.egress, schedule, driver);
        let arena = &mut *context.writes;
        let queue = *context.queue;
        let driver = &mut *context.driver;
        let claim = 'reserve: {
            let source = direct::Open::try_new(context.source).ok_or(Admission::Closed)?;
            let queued = queue.pending();
            let flow = flow::classify(&source.status(), context.state, queued);
            let selected =
                arena.select::<X::Wire, X::Mode>(&source, flow, homes, driver.state_token());
            let (direct, physical, target) = match selected {
                Ok(mut slot) => {
                    let selected = slot.home.get_mut();
                    if !LAZY {
                        recycle::Ticket::bind_mut(selected, &mut arena.direct)
                            .0
                            .0
                            .truncate(0);
                    } else if let Either::Right(bound) = selected {
                        bound.pin(&mut arena.direct).0.truncate(0);
                    }
                    break 'reserve Place::Direct(slot);
                }
                Err(rejected) => rejected,
            };
            let lane = queue.row.account();
            let prepared = if let bound::Limit::AtMost(_, proof) = G::LIMIT
                && let Ok(bounds) = Q::try_from(queue.row.context())
                && let Some((waiting, stock)) = arena.headers_for::<X::Mode>()
            {
                Some((waiting, stock, proof, bounds))
            } else {
                None
            };
            let Some((waiting, stock, proof, bounds)) = prepared else {
                let Some(cause) =
                    arena.unqueued::<X::Mode>(direct, physical, target, lane, driver.regions_mut())
                else {
                    return Err(Admission::Rejected(Reject::Header));
                };
                context
                    .schedule
                    .ensure_send(context.source, driver.driver_ref());
                return Err(Admission::Deferred(cause));
            };
            let _ = arena.cancel_body(physical, target, driver.state_token());
            let Some(header) = waiting.claim(physical, target, driver.state_token(), stock) else {
                lane.cancel(driver.region_token());
                context
                    .schedule
                    .ensure_send(context.source, driver.driver_ref());
                return Err(Admission::Deferred(Deferred::Capacity));
            };
            let reserved = match bounds.poll(
                queue,
                region::Cells::from_token(driver.region_token()),
                target,
            ) {
                task::Poll::Ready(Ok(slots)) => slots,
                task::Poll::Ready(Err(cause)) => {
                    waiting.release(header, driver.state_token(), stock);
                    if matches!(cause, Full::Lane(_)) {
                        lane.cancel(driver.region_token());
                    }
                    super::cancel_idle(&mut context, queued);
                    return Err(Admission::Rejected(Reject::Geometry(cause)));
                }
                task::Poll::Pending => {
                    waiting.release(header, driver.state_token(), stock);
                    context
                        .schedule
                        .ensure_send(context.source, driver.driver_ref());
                    return Err(Admission::Deferred(Deferred::Capacity));
                }
            };
            Place::Queued(proof, arena.headers.stage(header), reserved, queued)
        };
        let claim = Claim {
            context,
            reservation: claim,
        };
        Ok(slot::Vacant::new(output).insert(Turn {
            claim: mem::Lease::open(claim, work),
        }))
    }
}
