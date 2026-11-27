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
use dope_test::harness::signals::LocalGate;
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

pub struct Eof {
    pub(crate) conn: LocalGate,
    pub(crate) partial: LocalGate,
    pub(crate) full: LocalGate,
    pub(crate) reason: close::Reason,
}

impl super::Limit for Eof {
    const MAX: usize = 2;
}

impl<'d> Parser<'d> for Value<&Terminal<Eof>> {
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
            let limit = input.limit();
            let (storage, state) = input.parts();
            *state = true;
            match storage.as_ref().len() {
                1 => self.input.partial.handle().hit(),
                2 => self.input.full.handle().hit(),
                _ => {}
            }
            codec::Step::wait_eof(storage, limit)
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
        let ended = 'decode: {
            let input = input.parts();
            let (storage, state) = input;
            let cause = if !*state {
                switch::Error::UnparsedEof
            } else if storage.as_ref() != b"TT" {
                switch::Error::TerminalBytes(storage.as_ref().to_vec())
            } else {
                break 'decode Ok(codec::Finish::Item(self.prepared()));
            };
            self.audit.faults.record(Switch(cause));
            Err(response::Delivery::Committed)
        };
        input.finish(self, ended, flow, work, ctx)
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
        self.retired(*context.reason(), self.input.reason, expected);
    }
}

impl<'d> Target<'d, KeyTag<0>, 1> for Value<&Terminal<Eof>> {}
