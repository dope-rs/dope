use o3::buffer::write::Sink as _;
use std::{cell::Cell, convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    random::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn::{self, write},
        handler::{self, Application, failures, retire, send},
    },
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::Identity;
use dope_test::harness::observe::VecCellExt as _;
use dope_test::harness::signals::Gate;
use o3::buffer::{bytes::TryRetain, resident, resident::bound::Unbounded};

pub const FIRST: &[u8; 13] = b"first-direct;";
pub const SECOND: &[u8; 14] = b"second-direct;";
pub const THIRD: &[u8; 13] = b"third-direct;";

type Payload<'d> = resident::Shared<'d>;
type Mode = egress::exec::Guaranteed<Unbounded>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum State {
    #[default]
    First,
    Second,
    Third,
    Done,
}

pub enum Event {
    Chunk(usize),
    Submit(State),
    Failed(Option<u8>, State, usize, usize),
    Write(Option<usize>, Result<(), write::error::Admission>),
    Close(State),
}

pub struct Body {
    pub(crate) gate: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
}

impl Body {
    fn submit<'d, ID: route::Identity>(
        &self,
        state: &mut State,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Identity, Payload<'d>, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let event = Event::Submit(*state);
        self.events.push(event);
        let (body, next) = match *state {
            State::First => (resident::Shared::from(&FIRST[..]), State::Second),
            State::Second => (resident::Shared::from(&SECOND[..]), State::Third),
            State::Third => (resident::Shared::from(&THIRD[..]), State::Done),
            State::Done => {
                conn.close_after();
                return;
            }
        };
        if *state == State::First {
            let before = conn.work().remaining();
            let mut output_slot = std::mem::MaybeUninit::uninit();
            let cause = match conn.try_output(driver, &mut output_slot) {
                Ok(mut output) => {
                    output.get_mut().header().write_byte(b'X').unwrap();
                    drop(output);
                    Some(7_u8)
                }
                Err(_) => None,
            };
            self.events.push(Event::Failed(
                cause,
                *state,
                before,
                conn.work().remaining(),
            ));
        }
        let mut capacity = None;
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let result = match conn.try_output(driver, &mut output_slot) {
            Ok(mut output) => {
                let prefix = output.get_mut().header();
                capacity = Some(prefix.remaining());
                *state = next;
                write::Output::try_publish(write::Output::stage(output, body), (), write::End::Open)
                    .ok().expect("body publication");
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        let event = Event::Write(capacity, result);
        self.events.push(event);
    }
}

impl<'d, ID: route::Identity> Application<'d, ID> for Body {
    type Conn = State;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Retirement = retire::Close;
    type Egress = Payload<'d>;
    type EgressTag = ();
    type EgressMode = Mode;
    type Input = receive::Borrowed;
    type Send = send::Run;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::default())
    }

    fn close(
        self: Pin<&mut Self>,
        state: &mut State,
        id: conn::Id<'d, ID>,
    ) {
        let event = Event::Close(*state);
        self.events.push(event);
        self.get_mut().gate.hit();
    }
}

impl<'d, ID: route::Identity> send::Drive<'d, ID> for Body {
    fn send(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'_, '_, 'd, ID, Identity, Self::Egress, (), Mode>,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        match *state {
            State::Done => conn.close_after(),
            State::First | State::Second | State::Third => {
                self.submit(state, conn, driver);
            }
        }
    }
}

impl<'d, ID: route::Identity> handler::Borrowed<'d, ID> for Body {
    fn chunk<R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: conn::Ctx<'_, '_, 'd, ID, Identity, Self::Egress, (), Mode>,
        chunk: R,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Outcome {
        let event = Event::Chunk(chunk.as_ref().len());
        self.events.push(event);
        self.submit(state, conn, driver);
        Outcome::Continue
    }
}
