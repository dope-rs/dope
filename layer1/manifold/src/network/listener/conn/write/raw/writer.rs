use crate::network::{
    conn::{
        egress::{
            self, Reject, credit, exec,
            reserve::{self, error::Full},
        },
        pool::{self, pending},
        slot::{transmit::outcome, types},
    },
    listener::{
        self, Queue,
        conn::{
            deadline::Kind,
            write::{self, Deferred, End, error::Admission},
        },
        writer::{
            flow,
            memory::{
                self,
                direct::{Direct, Progress, advance_send},
            },
            state, timers,
        },
    },
    wire,
};
use dope_core::{
    driver::{self, retained::flight, route::Identity, schedule::app},
    io::transfer,
};
use dope_net::link::egress::{Credit, data};
use o3::buffer::resident::bound;
use std::{ops::ControlFlow, task};

#[repr(C)]
pub(super) struct Writer<
    'a,
    'w,
    'd: 'a + 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
> {
    pub(super) source: &'a mut types::Control<'w, 'd, ID, W>,
    pub(super) send: &'a mut state::Send<'d, B, K>,
    pub(super) schedule: &'a mut timers::Schedule<'d, ID>,
    pub(super) writes: &'a mut memory::Arena<'d, ID, B, K>,
    pub(super) pending: pending::Handle<'a, 'd, ID>,
    pub(super) driver: &'a mut driver::Local<'d>,
}

impl<'a, 'w, 'd: 'a + 'w, ID: Identity, W: wire::Spec + 'w + 'd, B: data::raw::Payload<'d>, K: Copy>
    Writer<'a, 'w, 'd, ID, W, B, K>
{
    pub(super) fn reserve<M: exec::Mode, Q: reserve::Geometry, G: bound::Bound>(
        &mut self,
        slots: &'a flight::raw::Slots<'d, ID>,
        queue: Queue<'a, 'd, B, K, M>,
    ) -> Result<write::raw::Claim<'a, 'd, ID, B, K, M, Q, G>, Admission>
    where
        for<'mode> Q: TryFrom<&'mode listener::Reserve<M>>,
    {
        let target = self.source.io().wake_target();
        let physical = pool::Physical::bind(self.source.key());
        let queued = queue.pending();
        let direct = match self.writes.try_claim::<W, M>(
            self.source,
            self.send,
            queue,
            queued,
            physical,
            target,
            self.driver.region_token(),
        ) {
            Ok(home) => return Ok(write::raw::Claim::Direct { home, slots }),
            Err(cause) => cause,
        };
        let header = self.writes.headers.member(physical);
        let prepared = match G::LIMIT {
            bound::Limit::AtMost(_, proof) => Q::try_from(&queue.pool.mode)
                .ok()
                .map(|bounds| (proof, bounds)),
            bound::Limit::Unbounded => None,
        };
        let Some((header, (proof, bounds))) = header.zip(prepared) else {
            let cause = match direct {
                memory::Deferred::Absent => {
                    let _ = self.writes.headers.cancel(physical, target);
                    None
                }
                memory::Deferred::Busy => match self.writes.cancel_wait(physical, target) {
                    ControlFlow::Continue(()) => Some(Deferred::OrderedDrain),
                    ControlFlow::Break(()) => None,
                },
                memory::Deferred::Capacity => Some(Deferred::Capacity),
            };
            credit::Lane::new(queue).cancel(self.driver.region_token());
            let Some(cause) = cause else {
                return Err(Admission::Rejected(Reject::Header));
            };
            self.schedule
                .ensure_send(self.source.key(), self.driver.driver_ref().clock().now());
            return Err(Admission::Deferred(cause));
        };
        let _ = self.writes.cancel_body(physical, target);
        let Some(header) = header.claim(target) else {
            credit::Lane::new(queue).cancel(self.driver.region_token());
            self.schedule
                .ensure_send(self.source.key(), self.driver.driver_ref().clock().now());
            return Err(Admission::Deferred(Deferred::Capacity));
        };
        if Q::CHECK_LANE
            && !credit::Lane::new(queue)
                .account()
                .fits(credit::Queued::new(Q::ENTRIES, bounds.resident()).amount())
        {
            // SAFETY: this unpublished header still borrows its issuing gate.
            unsafe { self.writes.headers.recycle(header) };
            credit::Lane::new(queue).cancel(self.driver.region_token());
            self.cancel_idle(queued);
            return Err(Admission::Rejected(Reject::Geometry(Full::Lane(
                Credit::new(Q::ENTRIES.into_credit(), bounds.resident()),
            ))));
        }
        let now = self.driver.driver_ref().clock().now();
        let reserved = match queue.poll_reserve(self.driver.region_token(), bounds, target) {
            task::Poll::Ready(Ok(slots)) => slots,
            task::Poll::Ready(Err(cause)) => {
                unsafe { self.writes.headers.recycle(header) };
                self.cancel_idle(queued);
                return Err(Admission::Rejected(Reject::Geometry(Full::Admission(
                    cause,
                ))));
            }
            task::Poll::Pending => {
                unsafe { self.writes.headers.recycle(header) };
                self.schedule.ensure_send(self.source.key(), now);
                return Err(Admission::Deferred(Deferred::Capacity));
            }
        };
        Ok(write::raw::Claim::Queued(G::store(
            proof,
            (
                listener::raw::Lease {
                    entry: header.into_raw(),
                },
                reserved,
                queue,
                queued,
            ),
        )))
    }

    pub(super) fn cancel_idle(&mut self, pending: egress::Pending) {
        if matches!(
            flow::current(&self.source.send_status(), self.send, pending),
            flow::Flow::Clear
        ) {
            self.schedule.roots.cancel(self.source.key(), Kind::Send);
        }
    }

    pub(super) fn end(&mut self, end: End) {
        match end {
            End::Open => {}
            End::Shutdown => self.source.shutdown(),
            End::Close => self.source.close_after(),
        }
    }

    pub(super) fn commit(&mut self, work: app::Lease<'a, 'd>, end: End) {
        let _permit = work.commit();
        self.end(end);
        self.pending.wake();
    }

    pub(super) fn begin_direct(
        &mut self,
        home: memory::DirectSlot<'d, B, K>,
        slots: &flight::raw::Slots<'d, ID>,
        total: transfer::NonZero,
        body: Option<transfer::NonZero>,
        work: app::Lease<'a, 'd>,
        end: End,
    ) {
        self.send.begin(Direct {
            home,
            body,
            progress: Progress::new(total),
        });
        self.schedule
            .ensure_send(self.source.key(), self.driver.driver_ref().clock().now());
        let progress = advance_send(self.source, self.send, slots, self.pending, self.driver);
        let _permit = work.commit();
        self.end(end);
        if !matches!(progress, outcome::Progress::Submitted) {
            self.pending.wake();
        }
    }
}
