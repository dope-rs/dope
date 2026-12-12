use crate::app::receive;
use crate::client::conn;
use crate::network::listener::conn::deadline::Kind;
use crate::network::{
    Setup,
    conn::{Cause, Stated, setup::Native},
};
use std::mem::{align_of, size_of};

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
use dope_net::link::egress::data;
use o3::{
    base::num::bounded,
    mem::{self, Rejected, slot::Occupied},
};

use crate::network::{
    conn::{
        egress::{self, exec},
        event, identity,
        pool::{self, pending},
        slot::types,
    },
    listener::{
        self, Queue,
        runtime::accept,
        writer::{flow, state, timers::Schedule},
    },
    wire::{self, receive::discard},
};

mod bundle;
pub mod deadline;
mod spec;
pub mod write;
pub use bundle::Bundle;
pub use spec::Spec;
use write::body;

type Tagged<'a, S, G, K> = Occupied<'a, (egress::NonEmpty<S, G>, K)>;
type Sent<T> = Result<(), Rejected<T, body::Error>>;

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

impl Failure {
    pub const fn cause(&self) -> Cause {
        match self {
            Self::Option(_) | Self::Tuning(_) => Cause::Setup,
            Self::Submit(_) | Self::Park(_) => Cause::Capacity,
            Self::Receive(error) => Cause::transport(*error),
            Self::Application(_) => Cause::Application,
            Self::Write(_) => Cause::Egress,
            Self::Timeout(_) | Self::Deadline(_) => Cause::Timeout,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transmit {
    Send(conn::Transmit),
    Payload {
        offset: transfer::Len,
        length: transfer::Len,
        remaining: transfer::Len,
    },
}

impl From<conn::Transmit> for Transmit {
    fn from(failure: conn::Transmit) -> Self {
        Self::Send(failure)
    }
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

pub struct Ref<'a, 'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd, N: Native<'d> = Setup<'d>> {
    control: &'a types::Control<'w, 'd, ID, W, N>,
}

impl<'a, 'w, 'd, ID: Identity, W: wire::Spec + 'w + 'd, N: Native<'d>> Ref<'a, 'w, 'd, ID, W, N> {
    pub(super) fn new(control: &'a types::Control<'w, 'd, ID, W, N>) -> Self {
        Self { control }
    }

    pub fn id(&self) -> Id<'d, ID> {
        Id(self.control.key())
    }

    pub fn is_terminal(&self) -> bool {
        self.control.terminal.is_done()
    }
}

pub struct Drained<'a, 'w, 'd: 'w, ID: Identity, W: wire::Spec + 'w + 'd, N: Native<'d> = Setup<'d>>
{
    control: &'a mut types::Control<'w, 'd, ID, W, N>,
}

impl<'w, 'd, ID: Identity, W: wire::Spec + 'w + 'd, N: Native<'d>> Drained<'_, 'w, 'd, ID, W, N> {
    pub fn close_after(&mut self) {
        self.control.close_after(Cause::Drain);
    }
}

pub struct Retired<'a, 'd, ID: Identity> {
    id: Id<'d, ID>,
    failure: Option<&'a Failure>,
    transmit: Option<Transmit>,
    cause: Cause,
}

impl<'a, 'd, ID: Identity> Retired<'a, 'd, ID> {
    pub(in crate::network::listener) fn new(
        key: pool::Key<'d, ID>,
        failure: Option<&'a Failure>,
        transmit: Option<Transmit>,
        cause: Cause,
    ) -> Self {
        Self {
            id: Id::from_key(key),
            failure,
            transmit,
            cause,
        }
    }

    pub const fn cause(&self) -> Cause {
        self.cause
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

pub struct Ctx<'a, 'w, 'd: 'w, X: Spec<'d>> {
    pub(in crate::network::listener) schedule: Option<&'a mut Schedule<'d, X::Id>>,
    pub(in crate::network::listener) egress: Egress<'a, 'w, 'd, X>,
    pub(in crate::network::listener) work: app::Work<'a, 'd>,
}

type Lane<'a, 'w, 'd, X> = NativeEgress<
    'a,
    'w,
    'd,
    <X as Spec<'d>>::Id,
    <X as Spec<'d>>::Wire,
    <X as Spec<'d>>::Body,
    <X as Spec<'d>>::Tag,
    <X as Spec<'d>>::Native,
>;
type Drain<'a, 'w, 'd, X> =
    Drained<'a, 'w, 'd, <X as Spec<'d>>::Id, <X as Spec<'d>>::Wire, <X as Spec<'d>>::Native>;

pub(in crate::network::listener) struct Egress<'a, 'w, 'd: 'w, X: Spec<'d>> {
    pub(in crate::network::listener) native: Lane<'a, 'w, 'd, X>,
    pub(in crate::network::listener) writes:
        &'a mut listener::raw::Arena<'d, X::Id, X::Body, X::Tag, X::Native>,
    pub(in crate::network::listener) queue: Queue<'a, 'd, X::Body, X::Tag, X::Mode>,
}

pub(in crate::network::listener) struct NativeEgress<
    'a,
    'w,
    'd: 'w,
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    N: Native<'d>,
> {
    pub(in crate::network::listener) source: &'a mut types::Control<'w, 'd, ID, W, N>,
    pub(in crate::network::listener) state: &'a mut Control<'d, B, K>,
    pub(in crate::network::listener) slots: &'a flight::raw::Slots<'d, ID>,
    pub(in crate::network::listener) pending: pending::Handle<'a, 'd, ID>,
}

impl<'a, 'w, 'd, X: Spec<'d>> Ctx<'a, 'w, 'd, X> {
    pub(in crate::network::listener) fn progress(&mut self, driver: &driver::Local<'d>) {
        if self.egress.native.source.terminal.has_send() {
            self.egress.native.pending.wake();
        }
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.progress(self.egress.native.source, driver.driver_ref().clock().now());
        }
    }

    pub fn id(&self) -> Id<'d, X::Id> {
        Id(self.egress.native.source.key())
    }

    pub fn control(&self) -> &types::Control<'w, 'd, X::Id, X::Wire, X::Native> {
        self.egress.native.source
    }

    pub fn pending(&self) -> egress::Pending {
        if matches!(
            flow::current(
                &self.egress.native.source.send_status(),
                &self.egress.native.state.send,
                self.egress.queue.pending()
            ),
            flow::Flow::Clear,
        ) {
            egress::Pending::Absent
        } else {
            egress::Pending::Present
        }
    }

    pub fn failure(&self) -> Option<&Failure> {
        self.egress.native.state.failure.as_ref()
    }

    pub fn close_after(&mut self, cause: Stated) {
        self.egress.native.source.close_after(cause.into());
    }

    pub fn shutdown(&mut self) {
        self.egress.native.source.shutdown();
    }

    pub fn try_discard(&mut self, prefix: transfer::NonZero) -> discard::Start {
        self.egress.native.source.try_discard(prefix)
    }

    pub fn work(&self) -> app::Work<'a, 'd> {
        self.work
    }

    pub fn reject(&mut self, cause: Failure) {
        self.egress.native.source.close_after(cause.cause());
        self.egress.native.state.fail(cause);
    }

    pub fn try_ensure(&mut self, now: clock::Moment<'d>) -> Result<(), deadline::Error> {
        let schedule = self
            .schedule
            .as_deref_mut()
            .ok_or(deadline::Error::Sealed)?;
        schedule.try_ensure(self.egress.native.source, now, None)
    }

    pub fn try_arm(&mut self, at: clock::Deadline<'d>) -> Result<(), deadline::Error> {
        let schedule = self
            .schedule
            .as_deref_mut()
            .ok_or(deadline::Error::Sealed)?;
        schedule.try_arm(self.egress.native.source, at)
    }

    pub fn cancel(&mut self) {
        if let Some(schedule) = self.schedule.as_deref_mut() {
            schedule.cancel(self.egress.native.source, Kind::Application);
        }
    }

    pub(in crate::network::listener) fn reborrow(&mut self) -> Ctx<'_, 'w, 'd, X> {
        Ctx {
            schedule: self.schedule.as_deref_mut(),
            egress: Egress {
                native: NativeEgress {
                    source: &mut *self.egress.native.source,
                    state: &mut *self.egress.native.state,
                    slots: self.egress.native.slots,
                    pending: self.egress.native.pending,
                },
                writes: &mut *self.egress.writes,
                queue: self.egress.queue,
            },
            work: self.work,
        }
    }

    pub fn try_send<'body, S, const BRANCH: u8>(
        &mut self,
        value: Tagged<'body, S, <X::Mode as exec::Mode>::Bound, X::Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Sent<Tagged<'body, S, <X::Mode as exec::Mode>::Bound, X::Tag>>
    where
        X::Body: 'd,
        X::Tag: 'd,
        S: mem::raw::Convert<X::Body, BRANCH> + 'd,
    {
        write::raw::send(self, value, driver)
    }

    pub fn try_drain(self) -> Result<Drain<'a, 'w, 'd, X>, Self> {
        if matches!(self.pending(), egress::Pending::Present) {
            return Err(self);
        }
        Ok(Drained {
            control: self.egress.native.source,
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
            + align_of::<Id<'static, KeyTag<0>>>()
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
