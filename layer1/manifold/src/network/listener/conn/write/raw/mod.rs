use crate::network::{
    conn::{
        egress::{
            self, credit, exec,
            reserve::{error::Full, exact},
        },
        slot::transmit::direct,
    },
    listener::{
        self,
        conn::{
            Ctx, Sent, Spec, Tagged,
            write::{self, body},
        },
        writer::memory,
    },
};
use dope_core::driver;
use dope_net::link::egress::{Entries, data};
use o3::{
    base::Either,
    buffer::resident::bound,
    mem::{self, Rejected},
};
use std::{cell::UnsafeCell, task};

mod place;
mod staged;
mod turn;
mod writer;
use place::{Place, Storage, bind, length, queue_commit, queue_prefix};
pub use staged::Staged;
pub use turn::Turn;
use writer::{cancel_idle, select};

type Limit<'d, X> = <<X as Spec<'d>>::Mode as exec::Mode>::Bound;
type Reserved<'a, 'd, X, Q, G> =
    Placement<'a, 'd, <X as Spec<'d>>::Body, <X as Spec<'d>>::Tag, <X as Spec<'d>>::Native, Q, G>;
type Placement<'a, 'd, B, K, N, Q, G> = Place<
    listener::raw::Full<
        'a,
        UnsafeCell<memory::Flight<B, K, <B as data::raw::Payload<'d>>::Position>>,
        N,
    >,
    Storage<'a, 'd, Q, G>,
>;

pub struct Borrowed<'body, T>(&'body mut T);

pub(in crate::network::listener) fn send<'body, 'w, 'd: 'w, X, S, const BRANCH: u8>(
    ctx: &mut Ctx<'_, 'w, 'd, X>,
    value: Tagged<'body, S, Limit<'d, X>, X::Tag>,
    driver: &mut driver::Local<'d>,
) -> Sent<Tagged<'body, S, Limit<'d, X>, X::Tag>>
where
    X: Spec<'d, Tag: 'd>,
    S: mem::raw::Convert<X::Body, BRANCH> + 'd,
{
    use body::Error;

    let Some(work) = ctx.work.lease() else {
        ctx.egress.native.source.io().wake_target().wake();
        return Err(Rejected::new(value, Error::Deferred(write::Deferred::Turn)));
    };
    let Some(source) = direct::Open::try_new(ctx.egress.native.source) else {
        return Err(Rejected::new(value, Error::Closed));
    };
    let Some(schedule) = ctx.schedule.as_deref_mut() else {
        return Err(Rejected::new(value, Error::Closed));
    };
    let lane = credit::Lane::new(ctx.egress.queue);
    match ctx.egress.writes.select::<X::Wire, X::Mode, 0>(
        &source,
        ctx.egress.queue.pending(),
        &mut ctx.egress.native.state.send,
    ) {
        Ok([]) => {
            lane.cancel(driver.region_token());
            // SAFETY: the selected slot and open source stay exclusively owned here.
            unsafe {
                let total = ctx
                    .egress
                    .native
                    .state
                    .send
                    .home
                    .project_mut()
                    .write_body::<S, Limit<'d, X>, BRANCH>(value);
                memory::raw::DirectSlot::start(
                    &mut ctx.egress.native,
                    ctx.egress.writes,
                    memory::raw::Lengths::body(total),
                    driver,
                    schedule,
                    work,
                    (),
                );
            }
            return Ok(());
        }
        Err((direct, physical, target)) => {
            let source = source.into_inner();
            let geometry = value.0.geometry();
            let amount = credit::Amount::new(Entries::new(1), geometry.resident());
            if !lane.account().fits(amount) {
                let cause = match ctx.egress.writes.unqueued::<X::Mode>(
                    direct,
                    physical,
                    target,
                    lane,
                    driver.region_token(),
                ) {
                    Some(cause) => {
                        schedule.ensure_send(source, driver.driver_ref());
                        Error::Deferred(cause)
                    }
                    None => Error::Rejected(egress::Reject::Geometry(Full::Reserve(
                        exact::Failure::Lane {
                            lane: ctx.egress.queue.lane,
                            geometry,
                        },
                    ))),
                };
                return Err(Rejected::new(value, cause));
            }
            let _ = ctx.egress.writes.cancel_wait::<X::Mode>(physical, target);
            let token = driver.region_token();
            let taken = match exact::poll(ctx.egress.queue, token, geometry, target) {
                task::Poll::Pending => {
                    schedule.ensure_send(source, driver.driver_ref());
                    return Err(Rejected::new(
                        value,
                        Error::Deferred(write::Deferred::Capacity),
                    ));
                }
                task::Poll::Ready(Err(cause)) => {
                    return Err(Rejected::new(value, Error::Unavailable(cause)));
                }
                task::Poll::Ready(Ok(taken)) => taken,
            };
            let (value, tag) = value.into_inner();
            let body = <S as mem::raw::Convert<X::Body, BRANCH>>::into(value.into_inner());
            ctx.egress
                .queue
                .commit(token, taken, Either::Right(body), tag, geometry);
        }
    };
    let _permit = work.commit();
    ctx.egress.native.pending.wake();
    Ok(())
}

impl<'turn, 'a, 'w, 'd, X: Spec<'d>, G: bound::Bound, const LAZY: bool> mem::Return
    for Borrowed<'_, Turn<'turn, 'a, 'w, 'd, X, G, LAZY>>
{
    type Item = ();

    fn return_item(self, (): ()) {
        // SAFETY: the private lease constructor initialized the borrowed body.
        unsafe { self.0.drop_body() };
    }
}
