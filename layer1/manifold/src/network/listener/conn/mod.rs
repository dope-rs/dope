use std::mem;

use dope_core::{
    driver::{
        result,
        retained::flight,
        route,
        route::{Identity, KeyTag, indices},
        schedule::{app, clock, ready, ready::task::owner},
    },
    io::transfer,
};
use dope_net::link::egress::data;
use o3::base::num::bounded;

use crate::{
    network::connection::identity,
    network::{
        connection::{
            egress::{self, credit, exec, metadata},
            event,
            pool::{self, pending},
            slot::{transmit, types},
        },
        listener::writer::{self, deadline as schedule, flow, memory},
        wire::{
            self,
            receive::{self, discard, mode},
        },
    },
};

pub mod write;
use write::body;
pub mod deadline;

pub enum Failure {
    Option(dope_core::Errno),
    Submit(result::SubmitError),
    Tuning(dope_core::Errno),
    Receive(dope_core::Errno),
    Application(crate::app::receive::Failure),
    Park(event::ParkError),
    Write(body::Failure),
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

pub(in crate::network::listener) mod state;

pub(in crate::network::listener) use state::State;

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

pub(in crate::network::listener) type Queue<'a, 'd, B, K, M> = metadata::Queue<
    'a,
    'd,
    writer::Payload<B>,
    K,
    credit::Ready<'d>,
    writer::Reserve<M>,
    <writer::Payload<B> as data::raw::Payload<'d>>::Position,
>;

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
    pub(in crate::network::listener) state: &'a mut state::Control<'d, B, K>,
    pub(in crate::network::listener) schedule: Option<&'a mut schedule::Schedule<'d, ID>>,
    pub(in crate::network::listener) writes: &'a mut memory::Arena<'d, ID, B, K>,
    pub(in crate::network::listener) slots: &'a flight::Slots<'d, ID>,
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

    pub fn negotiated_protocol(&self) -> std::task::Poll<Option<&[u8]>> {
        W::negotiated_protocol::<ID>(self.source.wire())
    }

    pub fn pending_output(&self) -> egress::Pending {
        if matches!(self.flow(self.queue.pending()), flow::Flow::Clear) {
            egress::Pending::Absent
        } else {
            egress::Pending::Present
        }
    }

    pub fn failure(&self) -> Option<&Failure> {
        self.state.failure.as_ref()
    }

    pub fn transmit(&self) -> Option<Transmit> {
        self.state.send.error()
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

    pub fn discard(&mut self, prefix: discard::Prefix) -> discard::Start
    where
        W::Receive: receive::Policy<W, Discard = mode::Enabled>,
    {
        self.source.try_discard(prefix)
    }

    pub fn work(&self) -> app::Work<'a, 'd> {
        self.work
    }

    pub fn wake_target(&self) -> ready::Target<'d> {
        self.source.io().wake_target()
    }

    pub fn is_closing(&self) -> bool {
        self.source.is_draining() || self.source.is_closing()
    }

    pub fn reject_write(&mut self, cause: body::Failure) {
        self.state.fail(Failure::Write(cause));
        self.source.close_after();
    }

    pub fn try_ensure_deadline(&mut self, now: clock::Moment<'d>) -> Result<(), deadline::Error> {
        let schedule = self
            .schedule
            .as_deref_mut()
            .ok_or(deadline::Error::Sealed)?;
        schedule.try_ensure(self.source, now)
    }

    pub fn try_arm_deadline(&mut self, at: clock::Deadline<'d>) -> Result<(), deadline::Error> {
        let schedule = self
            .schedule
            .as_deref_mut()
            .ok_or(deadline::Error::Sealed)?;
        schedule.try_arm(self.source, at)
    }

    pub fn cancel_deadline(&mut self) {
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.cancel_app(self.source);
        }
    }

    pub fn reject_deadline(&mut self, cause: deadline::Error) {
        self.state.fail(Failure::Deadline(cause));
        self.source.close_after();
    }

    pub(in crate::network::listener) fn flow(&self, pending: egress::Pending) -> flow::Flow {
        let sending = self.source.send_status();
        flow::unheld(&sending, &self.state.send, pending).observe(&sending)
    }

    pub(in crate::network::listener) fn progress(&mut self, now: clock::Moment<'d>) {
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.progress(self.source, now);
        }
    }

    pub(in crate::network::listener) fn ensure_send(&mut self, now: clock::Moment<'d>) {
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.ensure_send(self.source, now);
        }
    }

    pub(in crate::network::listener) fn cancel_send(&mut self) {
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.cancel_send(self.source);
        }
    }
}

impl<'a, 'w, 'd: 'w, ID: Identity, W, B, K, M> Ctx<'a, 'w, 'd, ID, W, B, K, M>
where
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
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

    pub(super) fn try_drain(self) -> Result<Drained<'a, 'w, 'd, ID, W>, Self> {
        if matches!(self.pending_output(), egress::Pending::Present) {
            return Err(self);
        }
        Ok(Drained {
            control: self.source,
        })
    }
}

const _: () = assert!(mem::size_of::<Id<'static, KeyTag<0>>>() == mem::size_of::<route::Token>());
const _: () = assert!(mem::align_of::<Id<'static, KeyTag<0>>>() == mem::align_of::<route::Token>());
const _: () = assert!(
    mem::size_of::<Retired<'static, 'static, KeyTag<0>>>()
        == mem::size_of::<Id<'static, KeyTag<0>>>()
            + mem::size_of::<Option<&'static Failure>>()
            + mem::size_of::<Option<Transmit>>()
);
