use crate::{Errno, io::reactor::complete::Decode, ring::cqe::Value};

const IN: i32 = 0x0001;
const HUP: i32 = 0x0010;
const RDHUP: i32 = 0x2000;

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct Outcome(pub(super) i32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Invalid(i32);

/// The exact completion result rejected by its operation's contract.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(transparent)]
pub struct Returned(Outcome);

impl From<Outcome> for Returned {
    fn from(outcome: Outcome) -> Self {
        Self(outcome)
    }
}

impl Returned {
    pub fn value(value: Value) -> Self {
        Self(Outcome(value.get() as i32))
    }

    pub fn error(code: Errno) -> Self {
        Self(Outcome::from_error(code))
    }

    pub fn invalid(invalid: Invalid) -> Self {
        Self(Outcome(invalid.0))
    }
}

impl Outcome {
    pub const fn new(raw: i32) -> Self {
        Self(raw)
    }

    pub const fn raw(self) -> i32 {
        self.0
    }

    pub const fn from_error(code: Errno) -> Self {
        Self(-code.code().get())
    }

    pub fn decode(self) -> Decode<Value, Invalid> {
        let raw = self.0;
        if let Some(value) = Value::new(raw as u32) {
            return Decode::Value(value);
        }
        match Errno::try_from(raw.wrapping_neg()) {
            Ok(code) => Decode::Error(code),
            Err(_) => Decode::Invalid(Invalid(raw)),
        }
    }

    pub fn is_zero(self) -> bool {
        self.0 == 0
    }

    pub fn is_error(self) -> bool {
        self.0 < 0 && self.0 != i32::MIN
    }

    pub fn canceled(self) -> Result<(), Returned> {
        if self.0 == -libc::ENOENT || self.0 == -libc::ECANCELED || self.0 == -libc::EALREADY {
            Ok(())
        } else {
            Err(Returned::from(self))
        }
    }

    pub fn bytes(self) -> Result<Result<Value, Errno>, Returned> {
        match self.decode() {
            Decode::Value(value) => Ok(Ok(value)),
            Decode::Error(code) => Ok(Err(code)),
            Decode::Invalid(invalid) => Err(Returned::invalid(invalid)),
        }
    }

    pub fn unit(self) -> Result<Result<(), Errno>, Returned> {
        match self.decode() {
            Decode::Value(value) if value.get() == 0 => Ok(Ok(())),
            Decode::Value(value) => Err(Returned::value(value)),
            Decode::Error(code) => Ok(Err(code)),
            Decode::Invalid(invalid) => Err(Returned::invalid(invalid)),
        }
    }

    pub fn shutdown(self) -> Result<(), Returned> {
        if self.0 != 0 && self.0 & !(IN | HUP | RDHUP) == 0 {
            Ok(())
        } else {
            Err(Returned::from(self))
        }
    }

    pub fn stopped(self) -> Result<(), Returned> {
        if self.0 == -libc::ECANCELED {
            return Ok(());
        }
        self.shutdown()
    }

    pub fn aborted(self) -> Result<(), Returned> {
        if self.0 == -libc::ECANCELED || self.0 == -libc::ENOTCONN {
            Ok(())
        } else {
            Err(Returned::from(self))
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Returned>() == std::mem::size_of::<Outcome>());
    assert!(std::mem::align_of::<Returned>() == std::mem::align_of::<Outcome>());
    assert!(std::mem::size_of::<Option<Returned>>() == std::mem::size_of::<Option<Outcome>>());
    assert!(std::mem::size_of::<Value>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Invalid>() == std::mem::size_of::<i32>());
    assert!(std::mem::size_of::<Outcome>() == std::mem::size_of::<i32>());
    assert!(std::mem::size_of::<Decode<Value, Invalid>>() == 2 * std::mem::size_of::<u32>());
};
