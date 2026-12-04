use std::net::IpAddr;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::egress::exec,
            listener::{
                conn::{
                    self,
                    write::{self, error},
                },
                handler::{Application, events, failures},
            },
            wire::Identity,
        },
    },
    dope_test::harness::{observe::VecCellExt as _, signals::Gate},
    o3::buffer::{
        bytes::TryRetain,
        resident::{self, bound::Unbounded},
        storage,
        write::Sink as _,
    },
    std::{cell::Cell, convert, mem::MaybeUninit, pin::Pin, rc::Rc},
};

pub const FIRST: &[u8; 13] = b"first-direct;";
pub const SECOND: &[u8; 14] = b"second-direct;";
pub const THIRD: &[u8; 13] = b"third-direct;";

type Payload<'d> = storage::Shared<resident::State<'d>>;
type Mode = exec::Guaranteed<Unbounded>;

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
    Write(Option<usize>, Result<(), error::Admission>),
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
        driver: &mut driver::Local<'d>,
    ) {
        let event = Event::Submit(*state);
        self.events.push(event);
        let (body, next) = match *state {
            State::First => (
                storage::Shared::<resident::State<'_>>::from(&FIRST[..]),
                State::Second,
            ),
            State::Second => (
                storage::Shared::<resident::State<'_>>::from(&SECOND[..]),
                State::Third,
            ),
            State::Third => (
                storage::Shared::<resident::State<'_>>::from(&THIRD[..]),
                State::Done,
            ),
            State::Done => {
                conn.close_after();
                return;
            }
        };
        if *state == State::First {
            let before = conn.work().remaining();
            let mut slot = MaybeUninit::uninit();
            let cause = match write::raw::Output::try_new(&mut conn, driver, &mut slot) {
                Ok(mut output) => {
                    assert!(output.get_mut().header().write_byte(b'X').is_ok());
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
        let mut slot = MaybeUninit::uninit();
        let result = match write::raw::Output::try_new(&mut conn, driver, &mut slot) {
            Ok(mut output) => {
                let prefix = output.get_mut().header();
                capacity = Some(prefix.remaining());
                *state = next;
                assert!(
                    write::raw::Output::try_publish(
                        write::raw::Output::stage(output, body),
                        (),
                        write::End::Open
                    )
                    .is_ok()
                );
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        let event = Event::Write(capacity, result);
        self.events.push(event);
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Body {
    type Conn = State;
    type Build = convert::Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Payload<'d>;
    type EgressTag = ();
    type EgressMode = Mode;
    type Input = receive::Borrowed;
    const NOTIFY: bool = true;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(State::default())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Self::Egress, (), Mode>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let event = Event::Chunk(chunk.as_ref().len());
        self.events.push(event);
        self.submit(state, conn, driver);
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Body {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Payload<'d>, (), Mode>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Sent = reason {
            match *state {
                State::Done => conn.close_after(),
                State::First | State::Second | State::Third => {
                    self.submit(state, conn, driver);
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Body {
    fn closing(self: Pin<&mut Self>, state: &mut State, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            let event = Event::Close(*state);
            self.events.push(event);
            self.get_mut().gate.hit();
        }
    }
}
