use std::convert::Infallible;

use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::admit::Automatic,
    attempt, close, conn,
    session::{
        self, Retirement, Stored, Target,
        app::drain::Ready,
        codec::{
            self, Codec,
            staging::{Buffered, Limit},
        },
        response, turns,
    },
};
use o3::{
    base::cell::region,
    buffer::{
        self, hold,
        resident::{self, staging},
    },
};

use super::Terminal;
use crate::common::{
    manifold::client::{
        error::{self, Error::Switch},
        switch,
    },
    scenario::case::Value,
};

pub struct Reject;

pub enum Fault {
    Rejected,
    Invalid(switch::Error),
}

impl Codec for Terminal<Reject> {
    type Head<'input, 'd, R: buffer::Cursor>
        = Infallible
    where
        R: 'input,
        'd: 'input;
    type Error = Fault;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(1, 1)
    }
}

impl<'d> Stored<'d> for Value<&Terminal<Reject>> {
    type Delivery = response::Delivery<()>;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        storage: &mut S,
        state: &mut bool,
        budget: &resident::Budget<'d>,
        limit: Limit,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<Self::Delivery>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        codec::Input::commit(storage, budget, limit, |_| {
            let fault = if *state {
                Fault::Invalid(switch::Error::RepeatedReject)
            } else {
                *state = true;
                Fault::Rejected
            };
            Err(self.rejection(fault, *state))
        })
    }

    fn finish<S>(
        &mut self,
        input: &mut (S, bool),
        budget: &resident::Budget<'d>,
        limit: Limit,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> Result<codec::Finish<Self::Delivery>, Self::Delivery>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let (storage, state) = input;
        codec::Input::with(storage, budget, limit, |_| {
            if *state {
                Err(self.rejection(Fault::Invalid(switch::Error::RejectedEof), *state))
            } else {
                Ok(codec::Finish::Empty)
            }
        })
    }
}

impl Terminal<Reject> {
    fn rejection(&self, fault: Fault, rejected: bool) -> response::Delivery<()> {
        match fault {
            Fault::Invalid(cause) => {
                self.audit.faults.record(Switch(cause));
                response::Delivery::Committed
            }
            Fault::Rejected => {
                if !rejected {
                    self.audit
                        .faults
                        .record(Switch(switch::Error::RejectedState(rejected)));
                }
                self.prepared()
            }
        }
    }
}

impl<'d> session::Connected<'d> for Value<&Terminal<Reject>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.check_phase(self.phase.get(), 0);
    }
}

impl<'d> Retirement<'d> for Value<&Terminal<Reject>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: close::Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        self.check_phase(self.phase.get(), 3);
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        self.retired(context.reason(), close::Reason::Protocol, 3);
    }
}

impl<'d> Target<'d, KeyTag<0>, 1> for Value<&Terminal<Reject>> {}
