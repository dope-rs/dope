use std::mem::MaybeUninit;

use dope_core::driver::{self, schedule::app};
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
        self,
        conn::{
            Ctx, Spec,
            deadline::Kind,
            write::{Context, End, HEADER_CAPACITY, error},
        },
        writer::memory::DirectSlot,
    },
};

type Capacity = reserve::Capacity<HEADER_CAPACITY>;
type Prefix = reserve::Prefix<HEADER_CAPACITY>;
type Reservation<'turn, 'a, 'd, X, G, Q> = Place<
    'd,
    <X as Spec<'d>>::Id,
    <G as bound::Bound>::Finite,
    super::Held<'a, 'd, X>,
    <Q as reserve::Slots>::Slots<'turn, 'd, super::Payload<'d, X>, (), super::Mode<'d, X>>,
>;
type Output<'turn, 'a, 'w, 'd, X, const LAZY: bool> =
    Turn<'turn, 'a, 'w, 'd, X, super::Limit<'d, X>, LAZY>;
type Admission<'out, T> = Result<slot::Occupied<'out, T>, error::Admission>;

pub struct Turn<
    'turn,
    'a,
    'w,
    'd: 'a + 'w + 'turn,
    X: Spec<'d>,
    G: bound::Bound = super::Limit<'d, X>,
    const LAZY: bool = false,
    Q: reserve::Geometry = Capacity,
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
    Q: reserve::Geometry = Capacity,
> {
    pub(super) context: Context<'turn, 'a, 'w, 'd, X>,
    pub(super) reservation: Reservation<'turn, 'a, 'd, X, G, Q>,
}

impl<'turn, 'd, X: Spec<'d>, G: bound::Bound, Q: reserve::Geometry> mem::Return
    for Claim<'turn, '_, '_, 'd, X, G, Q>
{
    type Item = app::Lease<'turn, 'd>;

    fn return_item(self, work: Self::Item) {
        drop(self.settle::<false>(End::Open, work));
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>> Turn<'turn, 'a, 'w, 'd, X> {
    pub fn try_admit<'out, const LAZY: bool>(
        context: &'a mut Ctx<'turn, 'w, 'd, X>,
        driver: &'a mut driver::Local<'d>,
        turn: &'out mut MaybeUninit<Output<'turn, 'a, 'w, 'd, X, LAZY>>,
    ) -> Admission<'out, Output<'turn, 'a, 'w, 'd, X, LAZY>>
    where
        for<'mode> Capacity: TryFrom<&'mode listener::Reserve<X::Mode>>,
    {
        super::prepare(context, driver, slot::Vacant::new(turn))
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>> Turn<'turn, 'a, 'w, 'd, X, bound::AtMost<0>, false, Prefix> {
    pub fn try_prefix<'out>(
        context: &'a mut Ctx<'turn, 'w, 'd, X>,
        driver: &'a mut driver::Local<'d>,
        output: &'out mut MaybeUninit<Self>,
    ) -> Admission<'out, Self> {
        super::prepare(context, driver, slot::Vacant::new(output))
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, Q: reserve::Geometry>
    Claim<'turn, 'a, 'w, 'd, X, G, Q>
{
    fn settle<const FLUSH: bool>(
        self,
        end: End,
        mut work: app::Lease<'turn, 'd>,
    ) -> Option<app::Lease<'turn, 'd>> {
        let mut context = self.context;
        match self.reservation {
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
                    place::queue_commit(&mut context, work, end);
                    return None;
                }
                context.writes.headers.wake(header, state);
                slots.rollback(token);
                end.apply(context.source);
                super::cancel_idle(&mut context, pending);
            }
        }
        FLUSH.then_some(work)
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, Q: reserve::Geometry, const LAZY: bool>
    Turn<'turn, 'a, 'w, 'd, X, G, LAZY, Q>
{
    pub fn finish_wake(output: slot::Occupied<'_, Self>, end: End) {
        let target = output.claim.sink().context.source.0.wake_target();
        drop(Self::finish(output, end));
        target.wake();
    }

    pub fn finish(output: slot::Occupied<'_, Self>, end: End) -> Option<app::Lease<'turn, 'd>> {
        let (claim, work) = output.into_inner().claim.into_parts();
        claim.settle::<true>(end, work)
    }

    pub fn discard(output: slot::Occupied<'_, Self>, end: End) {
        let (claim, work) = output.into_inner().claim.into_parts();
        drop(claim.settle::<false>(end, work));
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
