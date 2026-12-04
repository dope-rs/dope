use crate::app::receive;
use crate::network::conn::egress::credit::Access as _;
use crate::network::listener::conn::deadline::Kind;
use std::ops::ControlFlow;
use std::{
    mem::{MaybeUninit, align_of, size_of},
    task,
};

use dope_core::{
    driver::{
        self, result,
        retained::flight,
        route,
        route::{Identity, KeyTag, indices},
        schedule::{app, clock, ready::task::owner},
    },
    io::transfer,
};
use dope_net::link::egress::{Entries, Resident, data};
use o3::{
    base::{Either, num::bounded},
    mem::{self, Rejected, slot},
};

use crate::network::{
    conn::{
        egress::{
            self, credit, exec,
            reserve::{error::Full, exact},
        },
        event, identity,
        pool::{self, pending},
        slot::{
            transmit::{self, outcome},
            types,
        },
    },
    listener::{
        Queue,
        runtime::accept,
        writer::{
            flow,
            memory::{
                self,
                direct::{Direct, Progress, advance_send},
            },
            state,
            timers::Schedule,
        },
    },
    wire::{self, receive::discard},
};

pub mod write;
use write::body;
pub mod deadline;

pub enum Failure {
    Option(dope_core::Errno),
    Submit(result::SubmitError),
    Tuning(dope_core::Errno),
    Receive(dope_core::Errno),
    Application(receive::Failure),
    Park(event::ParkError),
    Write(egress::Failure),
    Timeout(deadline::Kind),
    Deadline(deadline::Error),
}

#[derive(Clone, Copy)]
pub enum Transmit {
    Io(event::SendFailure<dope_core::Errno>),
    Invalid(transmit::Invalid),
    Rejected(event::SendFailure<result::SubmitError>),
    Payload {
        offset: transfer::Len,
        length: transfer::Len,
        remaining: transfer::Len,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct Id<'d, ID: Identity>(pool::Key<'d, ID>);

impl<ID: Identity> owner::Identity for Id<'_, ID> {
    fn parts(self) -> (owner::Lane, owner::Generation) {
        (
            owner::Lane::from(self.0.lane()),
            owner::Generation::from_route(self.0.epoch()),
        )
    }
}

impl<'d, ID: Identity> Id<'d, ID> {
    pub(in crate::network::listener) fn from_key(key: pool::Key<'d, ID>) -> Self {
        Self(key)
    }

    pub(in crate::network::listener) const fn key(self) -> pool::Key<'d, ID> {
        self.0
    }

    pub const fn target(self) -> route::Target<'d, ID> {
        self.0.target()
    }

    pub const fn index(self) -> bounded::raw::U32<0, { route::SLOT_MASK as u32 }> {
        self.0.index()
    }
}

impl<ID: Identity> identity::Identity for Id<'_, ID> {
    fn slot(self) -> indices::SlotIndex {
        self.0.lane()
    }
}

pub(in crate::network::listener) struct State<'d, ID: Identity, C> {
    pub(in crate::network::listener) conn: C,
    pub(in crate::network::listener) admission: Option<accept::Admission<'d, ID>>,
}

pub struct Ref<'a, 'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd> {
    control: &'a types::Control<'w, 'd, ID, W>,
}

impl<'a, 'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd> Ref<'a, 'w, 'd, ID, W> {
    pub(super) fn new(control: &'a types::Control<'w, 'd, ID, W>) -> Self {
        Self { control }
    }

    pub fn id(&self) -> Id<'d, ID> {
        Id(self.control.key())
    }

    pub fn is_terminal(&self) -> bool {
        self.control.terminal.is_done()
    }
}

pub struct Drained<'a, 'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd> {
    control: &'a mut types::Control<'w, 'd, ID, W>,
}

impl<'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd> Drained<'_, 'w, 'd, ID, W> {
    pub fn id(&self) -> Id<'d, ID> {
        Id(self.control.key())
    }

    pub fn close_after(&mut self) {
        self.control.close_after();
    }
}

pub struct Retired<'a, 'd, ID: Identity> {
    id: Id<'d, ID>,
    failure: Option<&'a Failure>,
    transmit: Option<Transmit>,
}

impl<'a, 'd, ID: Identity> Retired<'a, 'd, ID> {
    pub(in crate::network::listener) fn new(
        key: pool::Key<'d, ID>,
        failure: Option<&'a Failure>,
        transmit: Option<Transmit>,
    ) -> Self {
        Self {
            id: Id::from_key(key),
            failure,
            transmit,
        }
    }

    pub fn id(&self) -> Id<'d, ID> {
        self.id
    }

    pub const fn failure(&self) -> Option<&Failure> {
        self.failure
    }

    pub const fn transmit(&self) -> Option<&Transmit> {
        self.transmit.as_ref()
    }

    pub const fn response_len(&self) -> usize {
        0
    }
}

pub struct Ctx<
    'a,
    'w,
    'd: 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
> {
    pub(in crate::network::listener) source: &'a mut types::Control<'w, 'd, ID, W>,
    pub(in crate::network::listener) state: &'a mut Control<'d, B, K>,
    pub(in crate::network::listener) schedule: Option<&'a mut Schedule<'d, ID>>,
    pub(in crate::network::listener) writes: &'a mut memory::Arena<'d, ID, B, K>,
    pub(in crate::network::listener) slots: &'a flight::raw::Slots<'d, ID>,
    pub(in crate::network::listener) pending: pending::Handle<'a, 'd, ID>,
    pub(in crate::network::listener) queue: Queue<'a, 'd, B, K, M>,
    pub(in crate::network::listener) work: app::Work<'a, 'd>,
}

impl<'a, 'w, 'd: 'w, ID: Identity, W, B, K, M> Ctx<'a, 'w, 'd, ID, W, B, K, M>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    pub fn id(&self) -> Id<'d, ID> {
        Id(self.source.key())
    }

    pub fn control(&self) -> &types::Control<'w, 'd, ID, W> {
        self.source
    }

    pub fn pending(&self) -> egress::Pending {
        if matches!(
            flow::current(
                &self.source.send_status(),
                &self.state.send,
                self.queue.pending()
            ),
            flow::Flow::Clear,
        ) {
            egress::Pending::Absent
        } else {
            egress::Pending::Present
        }
    }

    pub fn failure(&self) -> Option<&Failure> {
        self.state.failure.as_ref()
    }

    pub fn close_after(&mut self) {
        self.source.close_after();
    }

    pub fn shutdown(&mut self) {
        self.source.shutdown();
    }

    pub fn try_discard(&mut self, prefix: discard::Prefix) -> discard::Start {
        self.source.try_discard(prefix)
    }

    pub fn work(&self) -> app::Work<'a, 'd> {
        self.work
    }

    pub fn reject(&mut self, cause: Failure) {
        self.state.fail(cause);
        self.source.close_after();
    }

    pub fn try_ensure(&mut self, now: clock::Moment<'d>) -> Result<(), deadline::Error> {
        let schedule = self
            .schedule
            .as_deref_mut()
            .ok_or(deadline::Error::Sealed)?;
        schedule.try_ensure(self.source.key(), now, None)
    }

    pub fn try_arm(&mut self, at: clock::Deadline<'d>) -> Result<(), deadline::Error> {
        let schedule = self
            .schedule
            .as_deref_mut()
            .ok_or(deadline::Error::Sealed)?;
        schedule.try_arm(self.source.key(), at)
    }

    pub fn cancel(&mut self) {
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.roots.cancel(self.source.key(), Kind::Application);
        }
    }

    pub(in crate::network::listener) fn reborrow(&mut self) -> Ctx<'_, 'w, 'd, ID, W, B, K, M> {
        Ctx {
            source: &mut *self.source,
            state: &mut *self.state,
            schedule: self.schedule.as_deref_mut(),
            writes: &mut *self.writes,
            slots: self.slots,
            pending: self.pending,
            queue: self.queue,
            work: self.work,
        }
    }

    pub fn try_send<'body, S, const BRANCH: u8>(
        &mut self,
        value: slot::Occupied<'body, (egress::NonEmpty<S, M::Bound>, K)>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Rejected<slot::Occupied<'body, (egress::NonEmpty<S, M::Bound>, K)>, body::Error>>
    where
        B: 'd,
        K: 'd,
        S: mem::raw::Convert<B, BRANCH> + 'd,
    {
        use body::Error;

        let Some(work) = self.work.lease() else {
            self.source.io().wake_target().wake();
            return Err(Rejected::new(value, Error::Deferred(write::Deferred::Turn)));
        };
        let now = driver.driver_ref().clock().now();
        if self.source.send_status().is_closed() {
            return Err(Rejected::new(value, Error::Closed));
        }
        let Some(schedule) = self.schedule.as_deref_mut() else {
            return Err(Rejected::new(value, Error::Closed));
        };
        let target = self.source.io().wake_target();
        let physical = pool::Physical::bind(self.source.key());
        let queued = self.queue.pending();
        let progress = match self.writes.try_claim::<W, M>(
            self.source,
            &self.state.send,
            self.queue,
            queued,
            physical,
            target,
            driver.region_token(),
        ) {
            Ok(home) => {
                let geometry = value.0.geometry();
                let (value, tag) = value.into_inner();
                let frame = unsafe { &mut *home.home.as_ref().get() };
                frame.source.write((
                    <S as mem::raw::Convert<B, BRANCH>>::into(value.into_inner()),
                    MaybeUninit::new(tag),
                ));
                frame.position.write(B::Position::default());
                self.state.send.begin(Direct {
                    home,
                    body: Some(geometry.wire()),
                    progress: Progress::new(geometry.wire()),
                });
                schedule.ensure_send(self.source.key(), now);
                advance_send(
                    self.source,
                    &mut self.state.send,
                    self.slots,
                    self.pending,
                    driver,
                )
            }
            Err(direct) => {
                let geometry = value.0.geometry();
                let amount = credit::Amount::new(Entries::new(1), geometry.resident());
                if !credit::Lane::new(self.queue).account().fits(amount) {
                    let cause = match direct {
                        memory::Deferred::Absent => {
                            let _ = self.writes.headers.cancel(physical, target);
                            None
                        }
                        memory::Deferred::Busy => match self.writes.cancel_wait(physical, target) {
                            ControlFlow::Continue(()) => Some(write::Deferred::OrderedDrain),
                            ControlFlow::Break(()) => None,
                        },
                        memory::Deferred::Capacity => Some(write::Deferred::Capacity),
                    };
                    credit::Lane::new(self.queue).cancel(driver.region_token());
                    let cause = match cause {
                        Some(cause) => {
                            schedule.ensure_send(self.source.key(), now);
                            Error::Deferred(cause)
                        }
                        None => Error::Rejected(egress::Reject::Geometry(Full::Reserve(
                            exact::Failure::Lane {
                                lane: self.queue.lane,
                                geometry,
                            },
                        ))),
                    };
                    return Err(Rejected::new(value, cause));
                }
                let _ = self.writes.cancel_wait(physical, target);
                let token = driver.region_token();
                match self.queue.pool.credit.mode.poll(
                    token,
                    self.queue,
                    credit::Queued::one(geometry.resident()),
                    target,
                ) {
                    task::Poll::Pending => {
                        schedule.ensure_send(self.source.key(), now);
                        return Err(Rejected::new(
                            value,
                            Error::Deferred(write::Deferred::Capacity),
                        ));
                    }
                    task::Poll::Ready(Err(cause)) => {
                        return Err(Rejected::new(
                            value,
                            Error::Unavailable(exact::Failure::Tickets {
                                lane: self.queue.lane,
                                cause,
                            }),
                        ));
                    }
                    task::Poll::Ready(Ok(())) => {}
                }
                let Some(index) = self.queue.pool.store.take_one(token) else {
                    let lane = credit::Lane::new(self.queue);
                    credit::Ready::refund(token, lane, lane.account(), amount);
                    return Err(Rejected::new(
                        value,
                        Error::Unavailable(exact::Failure::Storage {
                            lane: self.queue.lane,
                            geometry,
                        }),
                    ));
                };
                let (value, tag) = value.into_inner();
                token
                    .borrow_mut(&self.queue.pool.store.node(index).cell)
                    .value
                    .write((
                        Either::Right(<S as mem::raw::Convert<B, BRANCH>>::into(
                            value.into_inner(),
                        )),
                        MaybeUninit::new(tag),
                    ));
                unsafe {
                    self.queue.publish(token, index, geometry, Resident::ZERO);
                }
                outcome::Progress::Idle
            }
        };
        let _permit = work.commit();
        if !matches!(progress, outcome::Progress::Submitted) {
            self.pending.wake();
        }
        Ok(())
    }

    pub fn try_drain(self) -> Result<Drained<'a, 'w, 'd, ID, W>, Self> {
        if matches!(self.pending(), egress::Pending::Present) {
            return Err(self);
        }
        Ok(Drained {
            control: self.source,
        })
    }
}

const _: () = assert!(size_of::<Id<'static, KeyTag<0>>>() == size_of::<route::Token>());
const _: () = assert!(align_of::<Id<'static, KeyTag<0>>>() == align_of::<route::Token>());
const _: () = assert!(
    size_of::<Retired<'static, 'static, KeyTag<0>>>()
        == size_of::<Id<'static, KeyTag<0>>>()
            + size_of::<Option<&'static Failure>>()
            + size_of::<Option<Transmit>>()
);

const _: () = {
    type Stored<'d> = State<'d, KeyTag<0>, ()>;
    let fields = size_of::<()>() + size_of::<Option<accept::Admission<'_, KeyTag<0>>>>();
    assert!(size_of::<Stored<'_>>() == fields.next_multiple_of(align_of::<Stored<'_>>()));
};

pub(crate) struct Control<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) send: state::Send<'d, B, K>,
    pub(in crate::network::listener) failure: Option<Failure>,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Default for Control<'d, B, K> {
    fn default() -> Self {
        Self {
            send: state::Send::new(None),
            failure: None,
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Control<'d, B, K> {
    pub(in crate::network::listener) fn fail(&mut self, failure: Failure) {
        self.failure.get_or_insert(failure);
    }
}

const _: () = {
    assert!(size_of::<receive::Failure>() == 6 * size_of::<usize>());
    assert!(size_of::<Option<Failure>>() == size_of::<receive::Failure>());
};
