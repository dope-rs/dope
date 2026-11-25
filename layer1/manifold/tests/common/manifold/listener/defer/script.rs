use o3::buffer::write::Sink as _;
use std::{convert, pin::Pin};

use dope_core::{
    driver::{self, route::Identity},
    random::Seed,
};
use dope_manifold::{
    app::receive::{self, Outcome},
    network::listener::{
        conn::{self, write, write::error},
        handler::{self, Application, failures, retire, send},
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_test::{
    alloc::Tracker,
    harness::signals::{Gate, Progress as _},
};
use o3::buffer::bytes::TryRetain;

use crate::common::manifold::wire::Deferred;

pub const BODY_LEN: usize = 1024 * 1024;
pub(crate) static BODY: [u8; BODY_LEN] = [0x52; BODY_LEN];

#[derive(Clone, Copy, Debug)]
pub enum State {
    Fresh,
    Done,
}

#[derive(Clone, Copy)]
pub enum Payload {
    Body,
    Prefix,
}

type Output<'d> = o3::buffer::resident::Shared<'d>;
type Mode = egress::exec::Guaranteed<o3::buffer::resident::bound::AtMost<BODY_LEN>>;

pub enum Event<'a> {
    Write(&'a Result<(), error::Admission>, (usize, usize)),
    Close {
        state: State,
        index: usize,
        done: u32,
        deferred: u32,
        closed: u32,
    },
    Chunk(usize),
}

pub struct App<F> {
    pub(crate) done: Gate,
    pub(crate) deferred: Gate,
    pub(crate) closed: Gate,
    pub(crate) payload: Payload,
    pub(crate) observe: F,
}

impl<F: for<'a> Fn(Event<'a>)> App<F> {
    pub(crate) fn attempt<'w, 'd: 'w, ID: Identity>(
        &self,
        state: &mut State,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Deferred, Output<'d>, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        match state {
            State::Fresh => {}
            State::Done => return,
        }
        let body = match self.payload {
            Payload::Body => Some(o3::buffer::resident::Shared::from(&BODY[..])),
            Payload::Prefix => None,
        };
        let measure = Tracker::begin();
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let result = match conn.try_output(driver, &mut output_slot) {
            Ok(mut output) => {
                let mut prefix = output.get_mut().header();
                *state = State::Done;
                prefix.write_byte(b'R').unwrap();
                match body {
                    Some(body) => write::Output::try_publish(
                        write::Output::stage(output, body), (), write::End::Close,
                    ).ok().expect("publication"),
                    None => write::Output::finish(output, write::End::Close),
                }
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        let activity = measure.finish();
        (self.observe)(Event::Write(
            &result,
            (activity.allocations, activity.allocated_bytes),
        ));
        if matches!(result, Ok(())) {
            self.done.hit();
        } else {
            self.deferred.hit();
        }
    }
}

impl<'d, ID: Identity, F: for<'a> Fn(Event<'a>)> Application<'d, ID> for App<F> {
    type Conn = State;
    type Build = convert::Infallible;
    type Wire = Deferred;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = Output<'d>;
    type EgressTag = ();
    type EgressMode = Mode;
    type Input = receive::Borrowed;
    type Send = send::Silent;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn accept(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: conn::Ctx<'_, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
    ) -> Outcome {
        conn.wake_target().wake();
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: conn::Ctx<'e, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.as_ref().get_ref().attempt(state, conn, driver);
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &State,
        _: conn::Ref<'_, '_, 'd, ID, Deferred>,
    ) -> CloseGate {
        match state {
            State::Fresh => CloseGate::Deferred,
            State::Done => CloseGate::Immediate,
        }
    }

    fn close(
        self: Pin<&mut Self>,
        state: &mut State,
        id: conn::Id<'d, ID>,
    ) {
        (self.observe)(Event::Close {
            state: *state,
            index: id.index().into_usize(),
            done: self.done.hits(),
            deferred: self.deferred.hits(),
            closed: self.closed.hits(),
        });
        self.as_ref().get_ref().closed.hit();
    }
}

impl<'d, ID: Identity, F: for<'a> Fn(Event<'a>)> handler::Borrowed<'d, ID> for App<F> {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        _: conn::Ctx<'_, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
        chunk: R,
        _: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        (self.observe)(Event::Chunk(chunk.as_ref().len()));
        Outcome::Continue
    }
}
