use o3::buffer::storage;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::write::Sink as _;
use std::{convert, pin::Pin};

use dope_core::{
    driver::{self, route::Identity, schedule::clock},
    driver::Seed,
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::listener::{
        conn,
        conn::write,
        handler::{Application, failures},
    },
};
use dope_manifold::network::conn::slot::types::CloseGate;
use dope_test::harness::{peer, signals::Gate};
use o3::buffer::{bytes::TryRetain, resident};

use crate::common::manifold::listener::finish::close::wire::Wire;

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
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;
    const NOTIFY: bool = true;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(Phase::Fresh)
    }

    fn eof(
        self: Pin<&mut Self>,
        state: &mut Phase<'d>,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: receive::End,
        driver: &mut driver::Local<'d>,
    ) {
        let input = match *state {
            Phase::Seen(input) => Ok(input),
            phase => Err(phase),
        }
        .expect("EOF before input");
        *state = Phase::Held(input);
        let mut output_slot = std::mem::MaybeUninit::uninit();
        let mut output = write::raw::Output::try_prefix(&mut conn, driver, &mut output_slot).expect("prefix admission");
        let mut prefix = output.get_mut().header();
        assert!(matches!(state, Phase::Held(_)));
        prefix.write_slice(REPLY).unwrap();
        write::raw::Output::finish(output, write::End::Open);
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

    fn close(
        self: Pin<&mut Self>,
        state: &mut Phase<'d>,
        _: conn::Id<'d, ID>,
    ) {
        assert!(matches!(state, Phase::Seen(_)));
        self.as_ref().get_ref().close.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Phase<'d>,
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        assert!(
            !chunk.as_ref().is_empty() && matches!(state, Phase::Fresh | Phase::Seen(_))
        );
        *state = Phase::Seen(driver.driver_ref().clock().now());
        Outcome::Continue
    }

    fn send(
        self: Pin<&mut Self>,
        state: &mut Phase<'d>,
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) {
        let input = match *state {
            Phase::Held(input) => Ok(input),
            phase => Err(phase),
        }
        .expect("send before EOF");
        assert!(input <= driver.driver_ref().clock().now());
        *state = Phase::Seen(input);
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
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(Stage::Fresh)
    }

    fn close(self: Pin<&mut Self>, state: &mut Stage,
 _: conn::Id<'d, ID>) {
        assert!(matches!(state, Stage::Seen));
        self.as_ref().get_ref().close.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Stage,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where 'w: 'call {
        assert!(!chunk.as_ref().is_empty());
        match *state {
            Stage::Fresh => {
                *state = Stage::Seen;
                let mut output_slot = std::mem::MaybeUninit::uninit();
                let mut output = write::raw::Output::try_prefix(&mut conn, driver, &mut output_slot).expect("prefix admission");
                let mut prefix = output.get_mut().header();
                assert!(matches!(state, Stage::Seen));
                prefix.write_slice(REPLY).unwrap();
                write::raw::Output::finish(output, write::End::Open);
                conn.shutdown();
                let mut output_slot = std::mem::MaybeUninit::uninit();
                assert!(matches!(
                    write::raw::Output::try_prefix(&mut conn, driver, &mut output_slot),
                    Err(write::error::Admission::Closed)
                ));
            }
            Stage::Seen => conn.close_after(),
        }
        Outcome::Continue
    }
}
