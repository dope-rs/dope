use dope_core::{driver::route::KeyTag, io::socket};
use dope_manifold::client::{
    app::admit::Automatic,
    attempt, close, conn,
    session::{
        self, Parser, Retirement, Target,
        app::drain::Ready,
        codec,
        response, turns,
    },
};
use o3::{
    base::cell::region,
    buffer::{
        self, hold,
        resident,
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

impl super::Limit for Reject {
    const MAX: usize = 1;
}

impl<'d> Parser<'d> for Value<&Terminal<Reject>> {
    type Response = response::Resume<(), ()>;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<response::Delivery<()>>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let (_, state) = input.parts();
            let fault = if *state {
                Fault::Invalid(switch::Error::RepeatedReject)
            } else {
                *state = true;
                Fault::Rejected
            };
            codec::Step::rejected(self.rejection(fault, *state))
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            let input = input.parts();
            let (_, state) = input;
            if *state {
                Err(self.rejection(Fault::Invalid(switch::Error::RejectedEof), *state))
            } else {
                Ok(codec::Finish::Empty)
            }
        };
        input.finish(self, ended, flow, work, ctx)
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
        self.retired(*context.reason(), close::Reason::Protocol, 3);
    }
}

impl<'d> Target<'d, KeyTag<0>, 1> for Value<&Terminal<Reject>> {}
