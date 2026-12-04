use std::net::IpAddr;
use {
    crate::common::manifold::listener::finish::close::wire::Wire,
    dope_core::driver::{self, Seed, route::Identity, schedule::clock},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::{egress::exec::Fallible, slot::types::CloseGate},
            listener::{
                conn::{
                    self,
                    write::{self, error},
                },
                handler::{Application, events, failures},
            },
        },
    },
    dope_test::harness::{peer, signals::Gate},
    o3::buffer::{bytes::TryRetain, resident, storage, write::Sink as _},
    std::{convert, mem::MaybeUninit, pin::Pin},
};

pub const REPLY: &[u8] = b"<<EOF-REPLY>>";

pub struct Fence {
    pub(crate) close: Gate,
}

#[derive(Clone, Copy, Debug)]
pub enum Phase<'d> {
    Fresh,
    Seen(clock::Moment<'d>),
    Held(clock::Moment<'d>),
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for Fence {
    type Conn = Phase<'d>;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;
    const NOTIFY: bool = true;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Phase::Fresh)
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &Phase<'d>,
        _: conn::Ref<'_, 'w, 'd, ID, Wire>,
    ) -> CloseGate {
        match state {
            Phase::Held(_) => CloseGate::Deferred,
            Phase::Fresh | Phase::Seen(_) => CloseGate::Immediate,
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Phase<'d>,
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty() && matches!(state, Phase::Fresh | Phase::Seen(_)));
        *state = Phase::Seen(driver.driver_ref().clock().now());
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Activity<'w, 'd, ID, Self> for Fence {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut Phase<'d>,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        match reason {
            events::Wake::Sent => {
                assert!(
                    match *state {
                        Phase::Held(input) => {
                            assert!(input <= driver.driver_ref().clock().now());
                            *state = Phase::Seen(input);
                            true
                        }
                        _ => false,
                    },
                    "send after EOF"
                );
            }
            events::Wake::Eof(_) => {
                assert!(
                    match *state {
                        Phase::Seen(input) => {
                            *state = Phase::Held(input);
                            let mut slot = MaybeUninit::uninit();
                            match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
                                Ok(mut output) => {
                                    assert!(output.get_mut().header().write_slice(REPLY).is_ok());
                                    write::raw::Output::finish(output, write::End::Open);
                                    true
                                }
                                Err(_) => false,
                            }
                        }
                        _ => false,
                    },
                    "EOF after input and prefix admission"
                );
            }
            _ => {}
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for Fence {
    fn closing(self: Pin<&mut Self>, state: &mut Phase<'d>, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            assert!(matches!(state, Phase::Seen(_)));
            self.as_ref().get_ref().close.hit();
        }
    }
}

pub struct Duplex {
    pub(crate) close: Gate,
}

#[derive(Clone, Copy, Debug)]
pub enum Stage {
    Fresh,
    Seen,
}

#[derive(Debug)]
pub enum Flow {
    First(peer::Error),
    Read(peer::Error),
    Second(peer::Error),
    Shutdown(peer::Error),
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for Duplex {
    type Conn = Stage;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Stage::Fresh)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Stage,
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            Wire,
            storage::Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        match *state {
            Stage::Fresh => {
                *state = Stage::Seen;
                let mut slot = MaybeUninit::uninit();
                assert!(
                    match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
                        Ok(mut output) => {
                            assert!(output.get_mut().header().write_slice(REPLY).is_ok());
                            write::raw::Output::finish(output, write::End::Open);
                            true
                        }
                        Err(_) => false,
                    },
                    "prefix admission"
                );
                conn.shutdown();
                let mut slot = MaybeUninit::uninit();
                assert!(matches!(
                    write::raw::Output::try_prefix(&mut conn, driver, &mut slot),
                    Err(error::Admission::Closed)
                ));
            }
            Stage::Seen => conn.close_after(),
        }
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for Duplex {
    fn closing(self: Pin<&mut Self>, state: &mut Stage, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            assert!(matches!(state, Stage::Seen));
            self.as_ref().get_ref().close.hit();
        }
    }
}
