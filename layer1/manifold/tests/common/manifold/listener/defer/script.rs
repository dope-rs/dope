use o3::buffer::{storage, resident};
use o3::buffer::write::Sink as _;
use std::{convert, pin::Pin};

use dope_core::{
    driver::{self, route::Identity},
    driver::Seed,
};
use dope_manifold::network::conn::egress;
use dope_manifold::network::conn::slot::types::CloseGate;
use dope_manifold::{
    app::receive::{self, Outcome},
    network::listener::{
        conn::{self, write, write::error},
        handler::{Application, failures},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::signals::{Gate, Progress as _},
};
use o3::buffer::bytes::TryRetain;

use dope_manifold::network::wire;

pub const BODY_LEN: usize = 1024 * 1024;
pub(crate) static BODY: [u8; BODY_LEN] = [0x52; BODY_LEN];

#[derive(Clone, Copy, Debug)]
pub enum State {
    Fresh,
    Done,
}

type Output<'d> = storage::Shared<resident::State<'d>>;
type Mode = egress::exec::Guaranteed<o3::buffer::resident::bound::AtMost<BODY_LEN>>;

pub struct App {
    pub(crate) done: Gate,
    pub(crate) deferred: Gate,
    pub(crate) closed: Gate,
}

impl App {
    pub(crate) fn attempt<'w, 'd: 'w, ID: Identity>(
        &self,
        state: &mut State,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, wire::Identity, Output<'d>, (), Mode>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            State::Fresh => {}
            State::Done => return,
        }
        let body = storage::Shared::<resident::State<'_>>::from(&BODY[..]);
        let measure = Tracker::begin();
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let result = match write::raw::Output::try_new(&mut conn, driver, &mut output_slot) {
            Ok(mut output) => {
                let mut prefix = output.get_mut().header();
                *state = State::Done;
                prefix.write_byte(b'R').unwrap();
                write::raw::Output::try_publish(
                    write::raw::Output::stage(output, body),
                    (),
                    write::End::Close,
                )
                .ok()
                .expect("publication");
                Ok(())
            }
            Err(cause) => Err(cause),
        };
        let activity = measure.finish();
        assert_eq!((activity.allocations, activity.allocated_bytes), (0, 0));
        assert!(matches!(
            result,
            Ok(()) | Err(error::Admission::Deferred(write::Deferred::Capacity))
        ));
        if matches!(result, Ok(())) {
            self.done.hit();
        } else {
            self.deferred.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for App {
    type Conn = State;
    type Build = convert::Infallible;
    type Wire = wire::Identity;
    type WireFailure = failures::Close;
    type Egress = Output<'d>;
    type EgressTag = ();
    type EgressMode = Mode;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut State,
        conn: conn::Ctx<'_, 'w, 'd, ID, wire::Identity, Output<'d>, (), Mode>,
    ) -> Outcome {
        conn.control().wake_target().wake();
        Outcome::Continue
    }

    fn activate<'e>(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: conn::Ctx<'e, 'w, 'd, ID, wire::Identity, Output<'d>, (), Mode>,
        driver: &mut driver::Local<'d>,
    ) {
        self.as_ref().get_ref().attempt(state, conn, driver);
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &State,
        _: conn::Ref<'_, 'w, 'd, ID, wire::Identity>,
    ) -> CloseGate {
        match state {
            State::Fresh => CloseGate::Deferred,
            State::Done => CloseGate::Immediate,
        }
    }

    fn close(self: Pin<&mut Self>, state: &mut State, id: conn::Id<'d, ID>) {
        let index = id.index().into_usize();
        let done = self.done.hits();
        let deferred = self.deferred.hits();
        let closed = self.closed.hits();
        assert!(
            matches!(state, State::Done),
            "fresh slot {index} closed: done={done}, deferred={deferred}, closed={closed}",
        );
        self.as_ref().get_ref().closed.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut State,
        _: conn::Ctx<'_, 'w, 'd, ID, wire::Identity, Output<'d>, (), Mode>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert_ne!(chunk.as_ref().len(), 0);
        Outcome::Continue
    }
}
