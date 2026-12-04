use std::net::IpAddr;
use {
    crate::common::manifold::listener::coupled::QUEUED_BODY,
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive,
        network::{
            conn::egress::{self, exec, reserve::exact},
            listener::{
                conn::{
                    self,
                    write::{self, body, error},
                },
                handler::{self, events, failures},
            },
            wire::Identity,
        },
    },
    dope_test::{alloc::Tracker, harness::signals::Gate},
    o3::{
        buffer::{
            bytes::TryRetain,
            resident::{self, bound},
            storage,
            write::Sink as _,
        },
        mem::{self, slot},
    },
    std::{cell::Cell, convert::Infallible, mem::MaybeUninit, pin::Pin, rc::Rc},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Fresh,
    Queued,
    Done,
}

pub enum Admission {
    Committed,
    Deferred(write::Deferred),
    Closed,
    Unavailable(exact::Failure),
    Rejected(egress::Reject),
}

impl<B> From<Result<(), mem::Rejected<B, body::Error>>> for Admission {
    fn from(admitted: Result<(), mem::Rejected<B, body::Error>>) -> Self {
        match admitted {
            Ok(()) => Self::Committed,
            Err(rejected) => match rejected.into_parts().1 {
                body::Error::Deferred(cause) => Self::Deferred(cause),
                body::Error::Closed => Self::Closed,
                body::Error::Unavailable(cause) => Self::Unavailable(cause),
                body::Error::Rejected(cause) => Self::Rejected(cause),
            },
        }
    }
}

#[derive(Default)]
pub struct Seen {
    pub chunks: Vec<usize>,
    pub admissions: Vec<(Admission, egress::Pending)>,
    pub attempts: Vec<Attempt>,
    pub closed: Option<State>,
}

pub struct Attempt {
    pub state: State,
    pub allocations: (usize, usize),
    pub result: Result<(), error::Admission>,
}

pub struct Prefix {
    pub(crate) gate: Gate,
    pub(crate) received: Gate,
    pub(crate) seen: Rc<Cell<Seen>>,
}

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Prefix {
    type Conn = State;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<0>>,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        let len = chunk.as_ref().len();
        let mut seen = self.seen.take();
        seen.chunks.push(len);
        self.seen.set(seen);
        if *state == State::Fresh {
            if conn.id().index().into_usize() == 0 {
                let body = egress::NonEmpty::<_, bound::AtMost<0>>::from_array(&QUEUED_BODY);
                let mut place = MaybeUninit::uninit();
                let body = slot::raw::Vacant::new(&mut place).insert((body, ()));
                let admitted = conn.try_send(body, driver).into();
                let event = (admitted, conn.pending());
                let mut seen = self.seen.take();
                seen.admissions.push(event);
                self.seen.set(seen);
            }
            *state = State::Queued;
            self.received.hit();
        }
        events::Wake::Activate.dispatch::<ID, Self>(self, state, conn, driver);
        receive::Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Activity<'w, 'd, ID, Self> for Prefix {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Identity,
            storage::Shared<resident::State<'d>>,
            (),
            exec::Guaranteed<bound::AtMost<0>>,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            if *state != State::Queued {
                return;
            }
            let measure = Tracker::begin();
            let mut slot = MaybeUninit::uninit();
            let cancel = conn.id().index().into_usize() == 1;
            let result = match write::raw::Output::try_new(&mut conn, driver, &mut slot) {
                Ok(mut output) => {
                    assert!(output.get_mut().header().write_byte(b'B').is_ok());
                    *state = State::Done;
                    if cancel {
                        drop(output);
                    } else {
                        assert!(
                            write::raw::Output::try_publish(
                                write::raw::Output::stage(
                                    output,
                                    storage::Shared::<resident::State<'_>>::from(&b"C"[..])
                                ),
                                (),
                                write::End::Close,
                            )
                            .is_ok()
                        );
                    }
                    Ok(())
                }
                Err(cause) => Err(cause),
            };
            if cancel && result.is_ok() {
                conn.close_after();
            }
            let activity = measure.finish();
            if !matches!(
                &result,
                Ok(()) | Err(error::Admission::Deferred(write::Deferred::Capacity))
            ) {
                conn.close_after();
            }
            let attempt = Attempt {
                state: *state,
                allocations: (activity.allocations, activity.deallocations),
                result,
            };
            let mut seen = self.seen.take();
            seen.attempts.push(attempt);
            self.seen.set(seen);
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Prefix {
    fn closing(self: Pin<&mut Self>, state: &mut State, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            let state = *state;
            let mut seen = self.seen.take();
            seen.closed = Some(state);
            self.seen.set(seen);
            self.gate.hit();
        }
    }
}
