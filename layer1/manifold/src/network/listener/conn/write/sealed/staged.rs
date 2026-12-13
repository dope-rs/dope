use dope_core::{driver::schedule::app, io::transfer};
use dope_net::link::egress::{Charge, ResidentSize, WireBytes, WireError, data, load};
use o3::{
    base::Either,
    buffer::{hold, resident::bound},
    depot::arena::linked::row::{self, Reservation as _},
    mem::{self, lease, slot},
};
use std::ops::ControlFlow;

use crate::network::{
    conn::egress::{self, credit},
    listener::{
        self,
        conn::{
            Spec,
            deadline::Kind,
            write::{Context, End},
        },
        writer::{memory::DirectSlot, state},
    },
};

use crate::network::listener::conn::write::sealed::{
    Pair, Place, Turn, Written, place, turn::Claim,
};

type Output<'out, 'turn, 'a, 'w, 'd, X, G, const LAZY: bool> =
    slot::Occupied<'out, Turn<'turn, 'a, 'w, 'd, X, G, LAZY>>;
type Backing<'out, T, B> = slot::Child<'out, T, (), mem::Lease<B, lease::Open>>;
type Stored<'a, 'd, X> =
    state::Staged<'a, 'd, <X as Spec<'d>>::Id, <X as Spec<'d>>::Body, <X as Spec<'d>>::Tag>;
type Measurement<'out, 'turn, 'a, 'w, 'd, X, G, const LAZY: bool> = (
    Staged<'out, 'turn, 'a, 'w, 'd, X, G, LAZY, 1>,
    usize,
    hold::Charge,
);
type Pending<'turn, 'd, X> = row::Pending<
    'turn,
    'd,
    listener::Prefix<'d, <X as Spec<'d>>::Id>,
    <X as Spec<'d>>::Body,
    <X as Spec<'d>>::Tag,
    transfer::NonZero,
    <credit::Ready<'d> as credit::Access<'d>>::Book,
    super::Mode<'d, X>,
>;

struct Body<'turn, 'a, 'w, 'd: 'a + 'w + 'turn, X: Spec<'d>, G: bound::Bound> {
    context: Context<'turn, 'a, 'w, 'd, X>,
    reservation: Place<'d, X::Id, G::Finite, Stored<'a, 'd, X>, Pending<'turn, 'd, X>>,
}

impl<'turn, 'd, X: Spec<'d>, G: bound::Bound> mem::Return for Body<'turn, '_, '_, 'd, X, G> {
    type Item = app::Lease<'turn, 'd>;

    fn return_item(self, work: Self::Item) {
        self.clear().return_item(work);
    }
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound> Body<'turn, 'a, 'w, 'd, X, G> {
    const MAXIMUM: usize = match G::LIMIT {
        bound::Limit::AtMost(maximum, _) => maximum,
        bound::Limit::Unbounded => usize::MAX,
    };

    fn clear(self) -> Claim<'turn, 'a, 'w, 'd, X, G> {
        let place = match self.reservation {
            Place::Direct(slot) => {
                let (body, stage) = slot.stage.take();
                let home = body.0.clear(&self.context.writes.direct);
                Place::Direct(state::Held {
                    home: slot.home.insert(Either::Right(home)),
                    stage,
                })
            }
            Place::Queued(proof, header, slots, pending) => {
                Place::Queued(proof, header, slots.clear(), pending)
            }
        };
        Claim {
            context: self.context,
            reservation: place,
        }
    }

    fn reject(self, work: app::Lease<'turn, 'd>) {
        let context = self.context;
        let arena = &mut *context.writes;
        let (token, state) = context.driver.regions_mut();
        let body = match self.reservation {
            Place::Direct(slot) => {
                context.queue.row.account().cancel(token);
                let body = arena.reject(slot.stage.take().0, slot.home, state);
                context.schedule.cancel(context.source, Kind::Send);
                Either::Left(body)
            }
            Place::Queued(_, header, slots, pending) => {
                arena.headers.wake(header, state);
                let body = slots.reject(token);
                super::cancel::<X>(context.source, context.state, context.schedule, pending);
                Either::Right(body)
            }
        };
        drop(work);
        drop(body);
    }

    fn written(&self) -> Written {
        match &self.reservation {
            Place::Direct(slot) => slot
                .stage
                .get()
                .0
                .view(&self.context.writes.direct)
                .0
                .written(),
            Place::Queued(_, header, ..) => self.context.writes.headers.view(header).written(),
        }
    }

    fn extent<const N: usize>(&self) -> (Charge, [hold::Charge; N])
    where
        [hold::Charge; N]: From<hold::Charge>,
    {
        extent(match &self.reservation {
            Place::Direct(slot) => slot.stage.get().0.get(&self.context.writes.direct),
            Place::Queued(_, _, slots, _) => match slots.get() {
                Either::Right(body) => body,
                Either::Left(_) => unreachable!("body"),
            },
        })
    }

    fn publish(
        self,
        charge: Charge,
        written: Written,
        pair: Pair,
        tag: X::Tag,
        end: End,
        work: app::Lease<'turn, 'd>,
    ) -> Result<(), egress::Failure> {
        let mut context = self.context;
        let actual = charge.resident().get();
        let place = match self.reservation {
            Place::Direct(slot) if actual <= Self::MAXIMUM => {
                context
                    .queue
                    .row
                    .account()
                    .cancel(context.driver.region_token());
                let (body, _) = slot.stage.take();
                let slot = DirectSlot(body.0.publish(&context.writes.direct, tag));
                slot.start(&mut context, pair, work, end);
                return Ok(());
            }
            Place::Queued(proof, header, slots, pending) => match slots.try_admit(actual) {
                Ok(slots) => {
                    let (first, second) = slots.split();
                    let (token, state) = context.driver.regions_mut();
                    match written.nonzero() {
                        Some(len) => place::queue_prefix(token, first, header, len),
                        None => {
                            context.writes.headers.wake(header, state);
                            first.rollback(token);
                        }
                    }
                    second.commit(token, pair.body, tag);
                    context.commit(work, end, ControlFlow::Continue(()));
                    return Ok(());
                }
                Err(slots) => Place::Queued(proof, header, slots, pending),
            },
            direct => direct,
        };
        Self {
            context,
            reservation: place,
        }
        .reject(work);
        Err(egress::Failure::Bound {
            charge,
            maximum: Self::MAXIMUM,
        })
    }
}

pub struct Staged<
    'out,
    'turn,
    'a,
    'w,
    'd: 'a + 'w + 'turn,
    X: Spec<'d>,
    G: bound::Bound,
    const LAZY: bool = true,
    const COUNT: usize = 0,
> {
    body: Backing<'out, Turn<'turn, 'a, 'w, 'd, X, G, LAZY>, Body<'turn, 'a, 'w, 'd, X, G>>,
    charge: [Charge; COUNT],
}

impl<'out, 'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, const LAZY: bool>
    Staged<'out, 'turn, 'a, 'w, 'd, X, G, LAZY>
{
    pub(super) fn new(
        output: Output<'out, 'turn, 'a, 'w, 'd, X, G, LAZY>,
        body: impl Into<X::Body>,
    ) -> Self {
        let (turn, vacant) = output.take();
        let (claim, work) = turn.claim.into_parts();
        let context = claim.context;
        let place = match claim.reservation {
            Place::Direct(selected) => {
                let arena = &mut context.writes.direct;
                let (choice, empty) = selected.home.take();
                let home = match choice {
                    Either::Left(ticket) => {
                        let mut home = ticket.bind(arena);
                        home.pin(arena).0.truncate(0);
                        home
                    }
                    Either::Right(home) => home,
                };
                Place::Direct(state::Staged {
                    home: empty,
                    stage: selected
                        .stage
                        .insert(DirectSlot(home.stage(arena, body.into()))),
                })
            }
            Place::Queued(proof, header, slots, pending) => {
                Place::Queued(proof, header, slots.stage_body(body.into()), pending)
            }
        };
        let body = mem::Lease::open(
            Body {
                context,
                reservation: place,
            },
            work,
        );
        Self {
            body: vacant.insert_after(body),
            charge: [],
        }
    }

    pub fn measure(output: Self) -> Measurement<'out, 'turn, 'a, 'w, 'd, X, G, LAZY> {
        let (charge, [observed]) = output.body.get().sink().extent();
        let measured = Staged {
            body: output.body,
            charge: [charge],
        };
        (measured, charge.bytes().get(), observed)
    }
}

impl<'out, 'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, const LAZY: bool, const COUNT: usize>
    Staged<'out, 'turn, 'a, 'w, 'd, X, G, LAZY, COUNT>
{
    pub fn clear(output: Self) -> Output<'out, 'turn, 'a, 'w, 'd, X, G, LAZY> {
        let (lease, vacant) = output.body.take();
        let (body, work) = lease.into_parts();
        vacant.insert(Turn {
            claim: mem::Lease::open(body.clear(), work),
        })
    }

    pub fn try_publish(output: Self, tag: X::Tag, end: End) -> Result<(), egress::Failure> {
        use egress::{Cause, Failure};

        let charge = output.charge();
        match output.plan(charge) {
            Ok((written, pair)) => {
                let (body, work) = output.body.take().0.into_parts();
                body.publish(charge, written, pair, tag, end, work)
            }
            Err(cause) => {
                let maximum = Body::<X, G>::MAXIMUM;
                let excess = charge.resident().get() > maximum;
                if !excess && matches!(cause, Cause::Payload(load::Error::Empty(_))) {
                    drop(Turn::finish(Self::clear(output), end));
                    return Ok(());
                }
                let (body, work) = output.body.take().0.into_parts();
                body.reject(work);
                Err(if excess {
                    Failure::Bound { charge, maximum }
                } else {
                    Failure::Mismatch(cause)
                })
            }
        }
    }

    pub fn try_commit(output: Self, tag: X::Tag, end: End) -> Result<(), egress::Failure> {
        let charge = output.charge();
        let (written, pair) = output.plan(charge).map_err(egress::Failure::Mismatch)?;
        let (body, work) = output.body.take().0.into_parts();
        body.publish(charge, written, pair, tag, end, work)
    }

    fn charge(&self) -> Charge {
        match self.charge.first() {
            Some(charge) => *charge,
            None => self.body.get().sink().extent::<0>().0,
        }
    }

    fn plan(&self, charge: Charge) -> Result<(Written, Pair), egress::Cause> {
        let geometry = charge.try_geometry().map_err(egress::Cause::Payload)?;
        let written = self.body.get().sink().written();
        let pair = Pair::try_new(written, geometry.wire())
            .map_err(WireError::Total)
            .map_err(egress::Cause::Wire)?;
        Ok((written, pair))
    }
}

fn extent<'d, const COUNT: usize>(body: &impl data::Payload<'d>) -> (Charge, [hold::Charge; COUNT])
where
    [hold::Charge; COUNT]: From<hold::Charge>,
{
    if COUNT == 0 {
        return (body.extent::<true>(), hold::Charge::default().into());
    }
    let (wire, charge) = body.measure::<true>();
    (
        Charge::new(WireBytes::new(wire), ResidentSize::new(charge.resident)),
        charge.into(),
    )
}
