use crate::common::contract::codec::{self, errors::Truncated};
use crate::common::manifold::client::switch::decode;
use crate::common::{
    Source,
    scenario::case::attempt::{Settlement, settle},
};
use dope_core::Errno;
use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    schedule::ready,
    settings::{self, claim::Needs, errors},
};
use dope_manifold::client::{Destination, app::failure::Observed};
use dope_manifold::{
    app::receive::{self, limits::Retention},
    client::{
        app::{self, SendEvents, connect::Full, request, resume},
        close, conn,
        session::{self, response::work},
    },
    network::{
        conn::egress::Pending,
        wire::{self, receive::Chunk},
    },
};
use dope_manifold::{
    client::{attempt, conn::open},
    network::conn::egress::reserve::exact,
};
use dope_manifold::{network::conn::egress::metadata::Queue, timing};
use dope_net::link::egress::{self, data};
use dope_test::harness::{
    observe::{self, Trace},
    signals::{Gate, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};
use std::{
    cell::{self, Cell},
    convert::Infallible,
    rc::Rc,
};

pub mod backoff;
pub mod kind;
pub mod probe;
pub mod send;
pub mod side;
pub mod switch;

pub trait Configure: settings::Resource {
    fn configured(&self) -> Result<settings::Config, errors::Claim>;
}
impl<T: settings::Resource> Configure for T {
    fn configured(&self) -> Result<settings::Config, errors::Claim> {
        Needs::from_tree(self)
            .and_then(|needs| needs.apply_to(settings::Config::for_profile::<timing::Balanced>()))
    }
}

pub mod connect;
pub mod finish;

/// Exact failures and terminal send counts observed from one application.
pub struct Report {
    pub(crate) faults: Trace<Error, 16>,
    pub(crate) sent: Cell<Option<usize>>,
    pub(crate) cancelled: Cell<Option<usize>>,
}

pub struct Case<S, E = ()> {
    pub(crate) audit: Rc<Report>,
    pub(crate) state: S,
    pub(crate) exhaustion: E,
}

pub trait Retire {
    type Payload;
    type Mode: request::Mode;
    const WATCH: bool = false;

    fn retired(&self, reason: &close::Reason);

    fn shutdown(&self) -> Option<Error> {
        None
    }
}

impl<S> app::Stop for &Case<S>
where
    Case<S>: Retire,
{
    fn stop(self) {
        if let Some(cause) = self.shutdown() {
            self.audit.faults.record(cause);
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, S: Input> app::Application<'w, 'd, W> for Case<S>
where
    Self: Retire,
    S::Observation: session::Observation<'d, Self, ()>,
    <Self as Retire>::Payload: data::Payload<'d>,
    for<'a> &'a Self: app::Prepare<'d, (), <Self as Retire>::Payload>,
{
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = <Self as Retire>::Payload;
    type Requests = <Self as Retire>::Mode;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(&*self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<true>())
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<()>>,
        reason: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        self.retired(reason);
    }

    fn stopping(&mut self) -> Option<impl app::Stop> {
        Self::WATCH.then_some(&*self)
    }
}

trait Discard {}

impl<'w, 'd: 'w, S: Discard> app::Owned<'w, 'd, wire::Identity> for Case<S>
where
    Self: app::Application<'w, 'd, wire::Identity, Continuation = resume::Complete>,
{
    const RETENTION: Retention = Retention::NONE;

    fn chunk(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        chunk: Chunk<'w, 'd, wire::Identity, crate::common::Open>,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure> {
        drop(chunk);
        Ok(())
    }
}

pub trait Input {
    type Observation;

    fn quarantine(&self, reason: close::Reason, audit: &Report);

    fn decode<'w, 'd: 'w, W, A>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, A, W>,
        work: &mut impl work::Admission,
    ) -> Result<bool, receive::Failure>
    where
        W: wire::Spec + 'd,
        A: session::Parser<'w, 'd, W, Codec = codec::Pending>,
    {
        codec::Pending::try_decode(input, work)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, S: Input, E> session::Parser<'w, 'd, W> for Case<S, E>
where
    Self: app::Application<'w, 'd, W, Continuation = resume::Retained>,
    S::Observation: session::Observation<'d, Self, Self::ConnState>,
{
    type Observation = S::Observation;
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.state.quarantine(reason, &self.audit);
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: Destination<'_, 'd, Self::Send>,
        _: &resident::Budget<'d, crate::common::Path>,
        work: &mut A,
        _: &conn::Closing,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        self.state.decode(input, work)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: Destination<'_, 'd, Self::Send>,
        _: &resident::Budget<'d, crate::common::Path>,
        work: &mut A,
        close: &impl close::Request,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if input.admit(work).is_pending() {
            return Ok(false);
        }
        if !input.parts().0.as_ref().is_empty() {
            close.request(close::Directive::reconnect(close::Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}

impl<S, E> AsRef<Report> for Case<S, E> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, S, E> app::Failed<'w, 'd, W> for Case<S, E>
where
    Self: app::Application<'w, 'd, W, Failure = Observed>,
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, S> app::Exhausted<'w, 'd, W> for Case<S>
where
    Self: app::Application<'w, 'd, W>,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(Error::Exhaust(cause));
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, C, S>
    app::Failed<'w, 'd, wire::Identity, ID, Source<'s, 'd, C, ID>> for Case<S>
where
    Self: app::Application<'w, 'd, wire::Identity, ID, Failure = Observed>,
{
    fn failed(
        &mut self,
        receipt: attempt::Completion<'_, 'd, ID, Source<'s, 'd, C, ID>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        settle(receipt, &self.audit.faults);
        self.audit.faults.record(Error::Connect(cause));
    }
}

impl<'s, 'w, 'd: 'w, ID: Identity + 'd, C, S>
    app::Exhausted<'w, 'd, wire::Identity, ID, Source<'s, 'd, C, ID>> for Case<S>
where
    Self: app::Application<'w, 'd, wire::Identity, ID>,
{
    fn exhaust(
        &mut self,
        receipt: attempt::Completion<'_, 'd, ID, Source<'s, 'd, C, ID>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        settle(receipt, &self.audit.faults);
        self.audit.faults.record(Error::Open(cause));
    }
}

pub(crate) struct SendCounts<'a, const RELEASE_FIRST: bool>(&'a Report);

impl<'d, T, ID: Identity, const RELEASE_FIRST: bool> SendEvents<'d, T, ID>
    for SendCounts<'_, RELEASE_FIRST>
{
    fn sent(self, _: conn::Id<'d, ID>, _: Pending, _: &mut region::Token<region::Identity<'d, 1>>) {
        self.0.record_sent();
    }

    fn cancel(
        self,
        payload: slot::Occupied<'_, T>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        if RELEASE_FIRST {
            drop(payload);
            self.0.cancelled();
        } else {
            self.0.cancelled();
            drop(payload);
        }
    }
}

impl Default for Report {
    fn default() -> Self {
        Self {
            faults: Trace::default(),
            sent: Cell::new(Some(0)),
            cancelled: Cell::new(Some(0)),
        }
    }
}

type Values<'a> = (cell::Ref<'a, [Error]>, [Option<usize>; 2]);

impl Report {
    fn connected<'d>(&self, expected: Option<ready::Target<'d>>, actual: ready::Target<'d>) {
        if expected != Some(actual) {
            self.faults
                .record(Error::Switch(switch::Error::TargetMismatch));
        }
    }

    fn closed(&self, conn: &Gate, closed: &Gate) {
        closed.hit();
        let conn = conn.hits();
        let closed = closed.hits();
        if closed > conn {
            self.faults.record(Error::Finish(finish::Error::Epoch {
                connected: conn,
                closed,
            }));
        }
    }

    fn prepared(&self, attached: bool, queue: &Queue<'_, '_, Shared>) {
        if !attached {
            self.faults
                .record(Error::Switch(switch::Error::Unregistered));
        }
        if !queue.is_empty() {
            self.faults
                .record(Error::Switch(switch::Error::PendingOutput));
        }
    }

    pub fn case<S>(self: &Rc<Self>, state: S) -> Case<S> {
        Case {
            audit: Rc::clone(self),
            state,
            exhaustion: (),
        }
    }

    pub(crate) fn send_counts<const RELEASE_FIRST: bool>(&self) -> SendCounts<'_, RELEASE_FIRST> {
        SendCounts(self)
    }

    pub fn values(&self) -> Result<Values<'_>, observe::Error> {
        let faults = self.faults.values()?;
        Ok((faults, [self.sent.get(), self.cancelled.get()]))
    }

    #[track_caller]
    pub fn assert_idle(&self) {
        let values = self.values();
        assert!(
            matches!(&values, Ok((faults, [Some(0), Some(0)])) if faults.is_empty()),
            "{values:?}"
        );
    }

    pub fn record_sent(&self) {
        self.sent
            .set(self.sent.get().and_then(|count| count.checked_add(1)));
    }

    pub fn cancelled(&self) {
        self.cancelled
            .set(self.cancelled.get().and_then(|count| count.checked_add(1)));
    }
}

#[derive(Debug)]
pub enum Error {
    Settlement(Settlement),
    Connect(attempt::ConnectFault),
    Exhaust(open::Exhaustion),
    Open(open::Exhaustion),
    Receive(Errno),
    Truncated(Truncated),
    Enqueue(egress::Rejection),
    Admit(exact::Failure),
    Decode(decode::Error),
    Send(send::Error),
    Finish(finish::Error),
    Probe(probe::Error),
    Connection(connect::Error),
    Switch(switch::Error),
    Kind(kind::Error),
    Side(side::Error),
}

impl From<connect::Error> for Error {
    fn from(cause: connect::Error) -> Self {
        Self::Connection(cause)
    }
}

impl From<Settlement> for Error {
    fn from(cause: Settlement) -> Self {
        Self::Settlement(cause)
    }
}
