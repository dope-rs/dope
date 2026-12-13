use crate::network::{
    conn::{
        egress::{
            self, credit, exec,
            metadata::pool::Taken,
            reserve::{error::Full, exact},
        },
        slot::transmit::direct,
    },
    listener::{
        self,
        conn::{
            Ctx, Spec, Tagged, Vacant,
            write::{self, Context, body},
        },
        writer::{flow, memory::DirectSlot, state},
    },
};
use dope_core::{
    driver::{self, schedule::app},
    io::transfer,
};
use dope_net::link::egress::Geometry;
use o3::{
    base::{Either, cell::region, num::bounded},
    depot::arena::linked::row,
    mem,
};
use std::{ops::ControlFlow, task};

mod place;
pub(super) mod staged;
pub(super) mod turn;
mod writer;
use place::Place;
use staged::Staged;
use turn::Turn;
use writer::{cancel, cancel_idle};

type Written = bounded::raw::U32<0, { write::HEADER_CAPACITY as u32 }>;
type Positive = bounded::raw::NonZeroU32<1, { write::HEADER_CAPACITY as u32 }>;

const _: () = {
    assert!(size_of::<Written>() == size_of::<transfer::Len>());
    assert!(size_of::<Positive>() == size_of::<Written>());
    assert!(size_of::<Option<Positive>>() == size_of::<Written>());
};

pub(in crate::network::listener) struct Pair {
    total: transfer::NonZero,
    body: transfer::NonZero,
}

impl Pair {
    pub(in crate::network::listener) fn into_parts(self) -> (transfer::NonZero, transfer::NonZero) {
        (self.total, self.body)
    }

    fn try_new(
        header: Written,
        body: transfer::NonZero,
    ) -> Result<Self, bounded::Overflow<{ transfer::MAX_BYTES as u32 }>> {
        Ok(Self {
            total: body.checked_add(header.widen().into())?,
            body,
        })
    }
}

type Limit<'d, X> = <<X as Spec<'d>>::Mode as exec::Mode>::Bound;
type Payload<'d, X> =
    listener::Payload<'d, <X as Spec<'d>>::Id, <X as Spec<'d>>::Body, <X as Spec<'d>>::Tag>;
type Mode<'d, X> = listener::Reserve<<X as Spec<'d>>::Mode>;
type Held<'a, 'd, X> =
    state::Held<'a, 'd, <X as Spec<'d>>::Id, <X as Spec<'d>>::Body, <X as Spec<'d>>::Tag>;
type Slot<'a, 'turn, 'd, X> =
    Either<Held<'a, 'd, X>, Taken<'turn, 'd, Payload<'d, X>, (), credit::Ready<'d>, Mode<'d, X>>>;

pub(in crate::network::listener::conn) struct Writer<'a, 'turn, 'w, 'd: 'w, X: Spec<'d>> {
    context: Context<'turn, 'a, 'w, 'd, X>,
    slot: Slot<'a, 'turn, 'd, X>,
}

impl<'a, 'turn, 'w, 'd, X: Spec<'d>> Writer<'a, 'turn, 'w, 'd, X> {
    pub(in crate::network::listener::conn) fn reserve(
        ctx: &'a mut Ctx<'turn, 'w, 'd, X>,
        driver: &'a mut driver::Local<'d>,
        geometry: Geometry,
    ) -> Result<Self, body::Error> {
        use body::Error;

        let schedule = ctx.schedule.as_deref_mut().ok_or(Error::Closed)?;
        let (context, homes) = Context::split(&mut ctx.egress, schedule, driver);
        let driver = &mut *context.driver;
        let source = direct::Open::try_new(context.source).ok_or(Error::Closed)?;
        let lane = context.queue.row.account();
        let flow = flow::classify(&source.status(), context.state, context.queue.pending());
        let slot = match context.writes.select::<X::Wire, X::Mode>(
            &source,
            flow,
            homes,
            driver.state_token(),
        ) {
            Ok(selected) => {
                lane.cancel(driver.region_token());
                Either::Left(selected)
            }
            Err((direct, physical, target)) => {
                let source = source.into_inner();
                let amount = [1, geometry.resident().raw()];
                if !lane.fits(amount) {
                    return Err(
                        match context.writes.unqueued::<X::Mode>(
                            direct,
                            physical,
                            target,
                            lane,
                            driver.regions_mut(),
                        ) {
                            Some(cause) => {
                                context.schedule.ensure_send(source, driver.driver_ref());
                                Error::Deferred(cause)
                            }
                            None => Error::Rejected(egress::Reject::Geometry(Full::Reserve(
                                exact::Failure::Lane {
                                    lane: context.queue.lane(),
                                    geometry,
                                },
                            ))),
                        },
                    );
                }
                let _ =
                    context
                        .writes
                        .cancel_wait::<X::Mode>(physical, target, driver.state_token());
                match exact::poll(
                    *context.queue,
                    region::Cells::from_token(driver.region_token()),
                    geometry,
                    target,
                ) {
                    task::Poll::Pending => {
                        context.schedule.ensure_send(source, driver.driver_ref());
                        return Err(Error::Deferred(write::Deferred::Capacity));
                    }
                    task::Poll::Ready(taken) => Either::Right(taken.map_err(Error::Unavailable)?),
                }
            }
        };
        Ok(Self { context, slot })
    }

    pub(in crate::network::listener::conn) fn commit<'body, S, const BRANCH: u8>(
        self,
        value: Tagged<'body, S, Limit<'d, X>, X::Tag>,
        geometry: Geometry,
        work: app::Lease<'turn, 'd>,
    ) -> Vacant<'body, S, Limit<'d, X>, X::Tag>
    where
        X::Tag: 'd,
        S: mem::raw::Convert<X::Body, BRANCH> + 'd,
    {
        let ((value, tag), vacant) = value.take();
        let body = <S as mem::raw::Convert<X::Body, BRANCH>>::into(value.into_inner());
        let mut context = self.context;
        match self.slot {
            Either::Left(held) => {
                let arena = &mut context.writes.direct;
                let slot = match held.home.take().0 {
                    Either::Left(ticket) => ticket.bind(arena),
                    Either::Right(home) => home,
                };
                let slot = DirectSlot(slot.insert(arena, (body, tag)));
                let wire = geometry.wire();
                slot.start(
                    &mut context,
                    Pair {
                        total: wire,
                        body: wire,
                    },
                    work,
                    write::End::Open,
                );
            }
            Either::Right(taken) => {
                let token = context.driver.region_token();
                let item = row::Item::new(body, tag);
                taken.commit(token, item, (), geometry);
                context.commit(work, write::End::Open, ControlFlow::Continue(()));
            }
        }
        vacant
    }
}
