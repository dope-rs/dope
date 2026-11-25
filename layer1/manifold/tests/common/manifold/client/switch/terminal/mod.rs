pub mod clean;
pub mod eof;
pub mod failure;
pub mod plaintext;
pub mod queued;
pub mod reject;

use std::cell::Cell;

use dope_core::driver::route::KeyTag;
use dope_manifold::client::{
    app::{connect::Full, failure::Observed, request},
    close, conn,
    session::{
        self,
        codec::{self, storage},
        response, turns,
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_test::harness::signals::LocalGate;
use o3::{
    base::{cell::region},
    buffer::{self, resident, storage::Shared},
};

use crate::common::{
    manifold::client::{Report, error, switch},
    scenario::case::Value,
};

pub struct Terminal<I> {
    pub(crate) input: I,
    pub(crate) audit: Report,
    pub(crate) phase: Cell<u8>,
    pub(crate) commit: LocalGate,
    pub(crate) settled: LocalGate,
    pub(crate) closed: LocalGate,
}

impl<I> Terminal<I> {
    pub fn new(input: I) -> Self {
        Self {
            input,
            audit: Report::default(),
            phase: Cell::new(0),
            commit: LocalGate::new(),
            settled: LocalGate::new(),
            closed: LocalGate::new(),
        }
    }

    fn check_phase(&self, actual: u8, expected: u8) {
        if actual != expected {
            self.audit
                .faults
                .record(error::Error::Switch(switch::Error::Phase {
                    actual,
                    expected,
                }));
        }
    }

    fn prepared(&self) -> response::Delivery<()> {
        self.check_phase(self.phase.replace(1), 0);
        response::Delivery::Prepared(())
    }

    fn retired(&self, actual: close::Reason, expected: close::Reason, phase: u8) {
        if actual != expected {
            self.audit
                .faults
                .record(error::Error::Switch(switch::Error::Close(actual)));
        }
        self.check_phase(self.phase.get(), phase);
        self.closed.handle().hit();
    }
}

impl<I> AsRef<Report> for Terminal<I> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<I> codec::Stateful for Terminal<I>
where
    Self: codec::Codec,
{
    type State<'d> = bool;
    type Storage<S> = S;

    fn state<'d>(&self, _: resident::Budget<'d>) -> bool {
        false
    }

    fn storage<'d, S>(&self, source: S, _: &bool) -> S {
        source
    }

    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }

    fn edit<S>(storage: &mut S) -> storage::Edit<'_, S> {
        storage::Edit::new(storage)
    }
}

impl<'d, I> session::Session<'d> for Value<&Terminal<I>>
where
    Terminal<I>: codec::Codec,
{
    type Codec = Terminal<I>;
    type Connect = Full;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;

    fn codec(&self) -> &Self::Codec {
        self
    }
}

impl<'d, I> session::Parser<'d> for Value<&Terminal<I>>
where
    Terminal<I>: codec::Codec,
    Self: session::Stored<'d, Codec = Terminal<I>, Delivery = response::Delivery<()>>,
{
    type Mode = codec::mode::Stored;
    type Response = response::Resume<(), ()>;
}

impl<'d, I> session::Resume<'d, (), ()> for Value<&Terminal<I>>
where
    Terminal<I>: codec::Codec,
{
    fn commit<A: response::work::Admission>(
        &mut self,
        _: response::Committed<()>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<()> {
        self.check_phase(self.phase.replace(2), 1);
        self.commit.handle().hit();
        response::Settlement::Yield(())
    }

    fn settle<A: response::work::Admission>(
        &mut self,
        _: response::Item<()>,
        _: &mut A,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Settlement<()> {
        self.check_phase(self.phase.replace(3), 2);
        self.settled.handle().hit();
        response::Settlement::Ready
    }
}

impl<'d, I> session::Output<'d> for Value<&Terminal<I>>
where
    Terminal<I>: codec::Codec,
{
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send, KeyTag<0>>,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if !context.sink.is_empty() {
            self.audit
                .faults
                .record(error::Error::Switch(switch::Error::PendingOutput));
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(&mut self, payload: o3::mem::slot::Occupied<'_, Self::Send>, _: &mut region::Token<region::Identity<'d, 1>>) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d, I> session::Scheduling<'d> for Value<&Terminal<I>> where Terminal<I>: codec::Codec {}
