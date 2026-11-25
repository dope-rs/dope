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
use dope_test::harness::signals::LocalGate;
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

pub struct Eof {
    pub(crate) conn: LocalGate,
    pub(crate) partial: LocalGate,
    pub(crate) full: LocalGate,
    pub(crate) reason: close::Reason,
}

impl Codec for Terminal<Eof> {
    type Head<'input, 'd, R: buffer::Cursor>
        = ()
    where
        R: 'input,
        'd: 'input;
    type Error = switch::Error;
    type Staging = Buffered;

    fn staging(&self) -> Result<staging::Plan, staging::Error> {
        staging::Plan::new(1, 2)
    }
}

impl<'d> Stored<'d> for Value<&Terminal<Eof>> {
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
        *state = true;
        match storage.as_ref().len() {
            1 => self.input.partial.handle().hit(),
            2 => self.input.full.handle().hit(),
            _ => {}
        }
        codec::Input::wait_eof(storage, budget, limit)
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
        codec::Input::with(storage, budget, limit, |input| {
            let cause = if !*state {
                switch::Error::UnparsedEof
            } else if input.as_slice() != b"TT" {
                switch::Error::TerminalBytes(input.as_slice().to_vec())
            } else {
                return Ok(codec::Finish::Item(self.prepared()));
            };
            self.audit.faults.record(Switch(cause));
            Err(response::Delivery::Committed)
        })
    }
}

impl<'d> session::Connected<'d> for Value<&Terminal<Eof>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        _: socket::Addr,
        _: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.check_phase(self.phase.get(), 0);
        self.input.conn.handle().hit();
    }
}

impl<'d> Retirement<'d> for Value<&Terminal<Eof>> {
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
        self.check_phase(self.phase.get(), 0);
    }

    fn disconnect(&mut self, context: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        let expected = if self.input.reason == close::Reason::Remote {
            3
        } else {
            0
        };
        self.retired(context.reason(), self.input.reason, expected);
    }
}

impl<'d> Target<'d, KeyTag<0>, 1> for Value<&Terminal<Eof>> {}
