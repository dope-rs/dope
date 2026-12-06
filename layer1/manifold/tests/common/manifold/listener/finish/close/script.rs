use std::net::IpAddr;
use std::{convert, mem::MaybeUninit, pin::Pin};

use dope_core::{
    driver::Seed,
    driver::{self, route::Identity},
};
use dope_manifold::{
    app::{receive, receive::Outcome},
    network::{
        conn::egress::{self, exec::Fallible},
        listener::{
            conn::{self, deadline, write, write::error},
            handler::{self, Application, events, failures},
        },
    },
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::buffer::{bytes::TryRetain, resident, storage, write::Sink as _, write::consume};

use crate::common::manifold::listener::finish::close::wire::Wire;

pub struct App<'a> {
    pub(crate) payload: Option<Vec<u8>>,
    pub(crate) close: Gate,
    pub(crate) chunk: Option<Gate>,
    pub(crate) timeout: Option<deadline::Kind>,
    pub(crate) abandon: bool,
    pub(crate) faults: &'a Trace<Failure, 4>,
}

#[derive(Debug)]
pub enum Failure {
    Admission(error::Admission),
    Output(consume::Error),
    Deadline(deadline::Error),
    Empty,
    State(u8),
    Close(u8),
    Timeout {
        abandon: bool,
        pending: bool,
    },
    Work {
        before: usize,
        after: usize,
    },
    Receipt,
    Expiry {
        expected: deadline::Kind,
        actual: Option<deadline::Kind>,
    },
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for App<'_> {
    type Conn = u8;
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
        Ok(0)
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut u8,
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
    ) -> handler::Timeout<'d> {
        let pending = matches!(conn.pending(), egress::Pending::Present);
        if !self.abandon || !pending {
            self.faults.record(Failure::Timeout {
                abandon: self.abandon,
                pending,
            });
            return handler::Timeout::CloseAfter;
        }
        let before = conn.work().remaining();
        for _ in 0..2 {
            {
                let mut slot = MaybeUninit::uninit();
                let mut output = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot)
                {
                    Ok(output) => output,
                    Err(cause) => {
                        self.faults.record(Failure::Admission(cause));
                        return handler::Timeout::CloseAfter;
                    }
                };
                if let Err(cause) = output.get_mut().header().write_byte(b'X') {
                    self.faults.record(Failure::Output(cause));
                    return handler::Timeout::CloseAfter;
                }
            }
            let after = conn.work().remaining();
            if after != before {
                self.faults.record(Failure::Work { before, after });
            }
        }
        if let Some(gate) = self.chunk.as_ref() {
            gate.hit();
        } else {
            self.faults.record(Failure::Receipt);
        }
        handler::Timeout::CloseAfter
    }

    fn drain<'e>(
        self: Pin<&mut Self>,
        _: &mut u8,
        _: conn::Ctx<'e, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) -> handler::Drain {
        handler::Drain::Complete
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut u8,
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
        if chunk.as_ref().is_empty() {
            self.faults.record(Failure::Empty);
            return Outcome::CloseAfter;
        }
        if let Some(gate) = self.as_ref().get_ref().chunk.as_ref() {
            gate.hit();
        }
        let Some(reply) = self.as_ref().get_ref().payload.as_ref() else {
            return Outcome::Continue;
        };
        let mut slot = MaybeUninit::uninit();
        let mut output = match write::raw::Output::try_prefix(&mut conn, driver, &mut slot) {
            Ok(output) => output,
            Err(cause) => {
                self.faults.record(Failure::Admission(cause));
                return Outcome::CloseAfter;
            }
        };
        let mut prefix = output.get_mut().header();
        if *state != 0 {
            self.faults.record(Failure::State(*state));
            return Outcome::CloseAfter;
        }
        *state = 1;
        if let Err(cause) = prefix.write_slice(reply) {
            self.faults.record(Failure::Output(cause));
            return Outcome::CloseAfter;
        }
        write::raw::Output::finish(output, write::End::Open);
        if self.abandon {
            match conn.try_ensure(driver.driver_ref().clock().now()) {
                Ok(()) => Outcome::Continue,
                Err(cause) => {
                    self.faults.record(Failure::Deadline(cause));
                    Outcome::CloseAfter
                }
            }
        } else {
            Outcome::CloseAfter
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for App<'_> {
    fn closing(self: Pin<&mut Self>, state: &mut u8, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing(_) => {
                if *state > 1 {
                    self.faults.record(Failure::Close(*state));
                }
                self.as_ref().get_ref().close.hit();
            }
            events::End::Retired(conn) => {
                if let Some(expected) = self.timeout {
                    let actual = match conn.failure() {
                        Some(conn::Failure::Timeout(kind)) => Some(*kind),
                        _ => None,
                    };
                    if actual != Some(expected) {
                        self.faults.record(Failure::Expiry { expected, actual });
                    }
                }
            }
        }
    }
}
