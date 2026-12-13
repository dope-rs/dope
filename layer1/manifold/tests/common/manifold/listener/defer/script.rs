use crate::common::manifold::listener::awaken;
use std::mem::MaybeUninit;
use {
    dope_core::driver::{self, Seed, route::Identity},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::{egress::exec, slot::types::CloseGate},
            listener::{
                conn::{
                    self,
                    write::{self, error},
                },
                handler::{Application, events, failures},
            },
            wire,
        },
    },
    dope_test::{
        alloc::Tracker,
        harness::signals::{Gate, Progress as _},
    },
    o3::buffer::{
        bytes::TryRetain,
        resident::{self, bound},
        storage,
        write::Sink as _,
    },
    std::{convert, pin::Pin},
};

pub const BODY_LEN: usize = 1024 * 1024;
pub(crate) static BODY: [u8; BODY_LEN] = [0x52; BODY_LEN];

#[derive(Clone, Copy, Debug)]
pub enum State {
    Fresh,
    Done,
}

type Output<'d> = storage::Shared<resident::State<'d>>;
type Mode = exec::Guaranteed<bound::AtMost<BODY_LEN>>;

pub struct App {
    pub(crate) done: Gate,
    pub(crate) deferred: Gate,
    pub(crate) closed: Gate,
}

impl App {
    pub(crate) fn attempt<'w, 'd: 'w, ID: Identity>(
        &self,
        state: &mut State,
        mut conn: conn::Ctx<'_, 'w, 'd, conn::Bundle<'d, ID, wire::Identity, Output<'d>, (), Mode>>,
        driver: &mut driver::Local<'d>,
    ) {
        match state {
            State::Fresh => {}
            State::Done => return,
        }
        let body = storage::Shared::<resident::State<'_>>::from(&BODY[..]);
        let measure = Tracker::begin();
        let mut backing = MaybeUninit::uninit();
        let result = match write::Turn::try_admit::<false>(&mut conn, driver, &mut backing) {
            Ok(mut output) => {
                let mut prefix = output.get_mut().header();
                *state = State::Done;
                assert!(prefix.write_byte(b'R').is_ok());
                assert!(
                    write::Staged::try_publish(
                        write::Turn::stage(output, body),
                        (),
                        write::End::Close
                    )
                    .is_ok()
                );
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
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Output<'d>;
    type EgressTag = ();
    type EgressMode = Mode;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(State::Fresh)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut State,
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        awaken(conn.control().wake_target())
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

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut State,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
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

impl<'w, 'd: 'w, ID: Identity> events::Activity<'w, 'd, ID, Self> for App {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            self.as_ref().get_ref().attempt(state, conn, driver);
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for App {
    fn closing(self: Pin<&mut Self>, state: &mut State, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { id, .. } = end {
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
    }
}
