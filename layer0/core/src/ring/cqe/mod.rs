use dope_sys::{
    io::{
        reactor::{
            complete::{self, Flags as _, Observe, Outcome as _, Record as _, flags::Meta as _},
        },
        socket::option::tuning::{self, Occupied as _},
    },
    kernel::{self, Returned as _},
    ring,
    table::{
        token,
        token::{frame, frame::Decode as _},
    },
};
pub(crate) use envelope::Envelope;
use o3::buffer::storage::provided::native;

use crate::{
    Backend, Errno,
    driver::{
        life::native::host::context::Context,
        result::poll::fault::{self, Violation},
        retained::flight,
        route, Shared,
    },
    io::{
        event::{batch::Flow, net::connect},
        socket::option,
        transfer,
    },
};

mod envelope;

type Token = <Backend as token::Source>::Token<Context>;
type Frame = <Token as token::Codec>::Frame;
type Tune = <Token as token::Codec>::Tuning;
type Selected<'d> = native::raw::Pending<'d, Shared>;
type Returned = <Backend as kernel::Source>::Returned;
type NativeEntry = <Backend as ring::Source>::Entry<Token>;
type Scalar = <NativeEntry as complete::Entry>::Outcome;
type Observation = <Backend as Observe<Token>>::Observation;
type Tuning =
    <Backend as tuning::Source>::Table<flight::raw::Echo, { option::MAX_STREAM_OPTIONS }>;
type Occupied<'state> =
    <Tuning as tuning::Table<flight::raw::Echo, { option::MAX_STREAM_OPTIONS }>>::Occupied<'state>;

#[repr(C)]
pub(crate) struct Entry {
    pub(crate) token: Token,
    pub(crate) outcome: Scalar,
    pub(crate) flags: <NativeEntry as complete::Entry>::Flags,
}

impl Entry {
    pub(crate) fn reject(&self, subject: fault::Subject, cause: Violation) -> fault::Fault {
        fault::Fault {
            observation: fault::Observation::new(Observation::new(
                self.token,
                self.outcome,
                self.flags,
            )),
            subject,
            violation: cause,
        }
    }



    pub(crate) fn flow(&self) -> Flow {
        self.flags.meta().flow()
    }

    fn is_plain(&self) -> bool {
        self.flags.0 == 0
    }


    pub(crate) fn unbound(&self) -> fault::Fault {
        self.reject(fault::Subject::Unbound, Violation::UserData)
    }

    pub(crate) fn frame(&self, control: Frame) -> frame::Control<Tune> {
        if self.is_plain() {
            control.decode()
        } else {
            frame::Control::Unknown
        }
    }

    pub(crate) fn control(&self, frame: Frame) -> fault::Fault {
        self.reject(fault::Subject::Control(frame.control()), Violation::Control)
    }



    fn bytes(&self) -> Result<Result<transfer::Len, Errno>, Violation> {
        self.plain()?;
        Ok(self
            .outcome
            .bytes()
            .map_err(Violation::Outcome)?
            .map(transfer::Len::from_bound))
    }

    fn unit(&self) -> Result<Result<(), Errno>, Violation> {
        self.plain()?;
        self.outcome.unit().map_err(Violation::Outcome)
    }

    fn plain(&self) -> Result<(), Violation> {
        if !self.is_plain() {
            return Err(Violation::Result);
        }
        Ok(())
    }

    fn tuning_value(
        &self,
        state: &Occupied<'_>,
        control: route::Control,
    ) -> Result<Result<u32, Errno>, fault::Fault> {
        let (expected, value) = state.output();
        let cause = match self.outcome.bytes() {
            Ok(Ok(actual)) if actual.get() as usize == expected => return Ok(Ok(value)),
            Ok(Ok(actual)) => Returned::value(actual),
            Ok(Err(error)) => return Ok(Err(error)),
            Err(error) => error,
        };
        Err(self.reject(
            fault::Subject::Control(control),
            fault::Violation::Outcome(cause),
        ))
    }
}

fn classify(errno: Errno, failed: bool) -> connect::Error {
    if failed {
        connect::Error::Option(errno)
    } else {
        connect::Error::Connect(errno)
    }
}
