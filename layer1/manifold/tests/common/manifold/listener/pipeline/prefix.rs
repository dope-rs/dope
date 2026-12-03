use o3::buffer::storage;
use o3::buffer::write::Sink as _;
use std::{cell::Cell, convert::Infallible, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    driver::Seed,
};
use dope_manifold::{
    app::receive,
    network::listener::{
        conn::{
            self, write,
            write::{body, error},
        },
        handler::{self, failures},
    },
};
use dope_manifold::network::{conn::egress::{self, reserve::exact}, wire::Identity};
use dope_test::{alloc::Tracker, harness::signals::Gate};
use o3::buffer::{bytes::TryRetain, resident, resident::bound};

use crate::common::manifold::listener::coupled::QUEUED_BODY;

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
    Rejected(write::Reject),
}

impl<B> From<Result<(), o3::mem::Rejected<B, body::Error>>> for Admission {
    fn from(admitted: Result<(), o3::mem::Rejected<B, body::Error>>) -> Self {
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

impl Prefix {
    fn drive<'d, ID: route::Identity>(
        &self,
        state: &mut State,
        conn: &mut conn::Ctx<'_, '_, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), egress::exec::Guaranteed<bound::AtMost<0>>>,
        driver: &mut driver::Local<'d>,
    ) {
        if *state != State::Queued {
            return;
        }
        let measure = Tracker::begin();
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let cancel = conn.id().index().into_usize() == 1;
        let result = match write::raw::Output::try_new(conn, driver, &mut output_slot) {
            Ok(mut output) => {
                output.get_mut().header().write_byte(b'B').expect("prefix capacity");
                *state = State::Done;
                if cancel {
                    drop(output);
                } else {
                    write::raw::Output::try_publish(
                        write::raw::Output::stage(output, storage::Shared::<resident::State<'_>>::from(&b"C"[..])),
                        (), write::End::Close,
                    ).ok().expect("reserved pair publication");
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

impl<'w, 'd: 'w, ID: route::Identity> handler::Application<'w, 'd, ID> for Prefix {
    type Conn = State;
    type Build = Infallible;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = egress::exec::Guaranteed<bound::AtMost<0>>;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'e, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), egress::exec::Guaranteed<bound::AtMost<0>>>,
        driver: &mut driver::Local<'d>,
    ) {
        self.drive(state, &mut conn, driver);
    }

    fn close(
        self: Pin<&mut Self>,
        state: &mut State,
        _: conn::Id<'d, ID>,
    ) {
        let state = *state;
        let mut seen = self.seen.take();
        seen.closed = Some(state);
        self.seen.set(seen);
        self.gate.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), egress::exec::Guaranteed<bound::AtMost<0>>>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where 'w: 'call {
        let len = chunk.as_ref().len();
        let mut seen = self.seen.take();
        seen.chunks.push(len);
        self.seen.set(seen);
        if *state == State::Fresh {
            if conn.id().index().into_usize() == 0 {
                let body = egress::NonEmpty::from_array(&QUEUED_BODY)
                    .try_bound::<bound::AtMost<0>>().ok().expect("static zero-resident body");
                let mut place = std::mem::MaybeUninit::uninit();
                let body = o3::mem::slot::raw::Vacant::new(&mut place).insert((body, ()));
                let admitted = conn.try_send(body, driver).into();
                let event = (admitted, conn.pending());
                let mut seen = self.seen.take();
                seen.admissions.push(event);
                self.seen.set(seen);
            }
            *state = State::Queued;
            self.received.hit();
        }
        self.drive(state, &mut conn, driver);
        receive::Outcome::Continue
    }
}
