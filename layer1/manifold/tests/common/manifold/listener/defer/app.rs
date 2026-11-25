use o3::buffer::write::Sink as _;
use std::{convert, pin::Pin};

use dope_core::{
    driver::{self, route::Identity},
    random::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, write, write::error},
        handler::{self, Application, failures, retire, send},
    },
};
use dope_manifold::network::connection::egress;
use dope_test::harness::signals::Gate;
use o3::buffer::bytes::TryRetain;

use crate::common::manifold::wire::Deferred;

pub(crate) const BODY: &[u8; 4] = b"body";

type Output<'d> = o3::buffer::resident::Shared<'d>;
type Mode = egress::exec::Guaranteed<o3::buffer::resident::bound::AtMost<4>>;

pub enum Event<'a> {
    Chunk(usize),
    Write(&'a Result<(), error::Admission>),
}

pub struct App<F> {
    pub(crate) done: Gate,
    pub(crate) ordered: Gate,
    pub(crate) closed: Gate,
    pub(crate) observe: F,
}

pub enum State {
    First,
    Last,
    Done,
}

impl<F: for<'a> Fn(Event<'a>)> App<F> {
    pub(crate) fn fill<'d, ID: Identity>(
        &self,
        state: &mut State,
        conn: &mut conn::Ctx<'_, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        loop {
            let (next, byte, close) = match state {
                State::First => (State::Last, b'A', false),
                State::Last => (State::Done, b'B', true),
                State::Done => return,
            };
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let result = match conn.try_output(driver, &mut output_slot) {
                Ok(mut output) => {
                    let mut prefix = output.get_mut().header();
                    *state = next;
                    prefix.write_byte(byte).unwrap();
                    let end = if close {
                        write::End::Close
                    } else {
                        write::End::Open
                    };
                    write::Output::try_publish(
                        write::Output::stage(output, o3::buffer::resident::Shared::from(&BODY[..])),
                        (), end,
                    )
                        .ok().expect("publication");
                    Ok(())
                }
                Err(cause) => Err(cause),
            };
            (self.observe)(Event::Write(&result));
            if matches!(result, Ok(())) {
                self.done.hit();
            } else {
                if matches!(
                    result,
                    Err(write::error::Admission::Deferred(
                        write::Deferred::OrderedDrain
                    ))
                ) {
                    self.ordered.hit();
                }
                return;
            }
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
    type Send = send::Run;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::First)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut State,
        conn: conn::Ctx<'_, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
    ) -> Outcome {
        conn.wake_target().wake();
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'e, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.as_ref().get_ref().fill(state, &mut conn, driver);
    }

    fn close(
        self: Pin<&mut Self>,
        state: &mut State,
        _: conn::Id<'d, ID>,
    ) {
        self.as_ref().get_ref().closed.hit();
    }
}

impl<'d, ID: Identity, F: for<'a> Fn(Event<'a>)> send::Drive<'d, ID> for App<F> {
    fn send(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.as_ref().get_ref().fill(state, &mut conn, driver);
    }
}

impl<'d, ID: Identity, F: for<'a> Fn(Event<'a>)> handler::Borrowed<'d, ID> for App<F> {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Deferred, Output<'d>, (), Mode>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        (self.observe)(Event::Chunk(chunk.as_ref().len()));
        self.as_ref().get_ref().fill(state, &mut conn, driver);
        Outcome::Continue
    }
}
