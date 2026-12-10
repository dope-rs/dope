use dope_sys::io::reactor::event::{Entry, kind};
use o3::depot::capacity::Limit;
use o3::{depot::array::bits, mem::slot};
use std::{mem, num::NonZero, time};

use dope_sys::io::socket::option::{Kind, Value};

use crate::{
    Errno,
    driver::{self, retained::flight},
    io::{
        fd::handles,
        socket::{Completion, pending},
    },
};

mod kinds;

/// Maximum number of distinct options represented by a stream-option set.
pub(crate) const MAX_STREAM_OPTIONS: usize = Kind::COUNT;

type Mask = bits::Set<Kind, MAX_STREAM_OPTIONS>;
const FIRST_SCALAR: usize = Kind::RecvBuffer as usize;
const SCALARS: usize = MAX_STREAM_OPTIONS - FIRST_SCALAR;

/// An explicit binary socket-option command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Switch {
    Off,
    On,
}

/// A socket-buffer request representable by the kernel ABI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Buffer(Value);

/// A positive, whole-second keep-alive period representable by the kernel ABI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Period(NonZero<u32>);

/// A positive keep-alive retry count representable by the kernel ABI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Retries(NonZero<u32>);

impl Switch {
    pub(crate) const fn value(self) -> Value {
        match self {
            Self::Off => Value::ZERO,
            Self::On => Value::from_enabled(true),
        }
    }
}

impl Buffer {
    const fn value(self) -> Value {
        self.0
    }
}

impl Period {
    const fn value(self) -> Value {
        Value::new(self.0.get() as i32)
    }
}

impl Retries {
    const fn value(self) -> Value {
        Value::new(self.0.get() as i32)
    }
}

/// Validated, allocation-free stream options owning every scalar retained by
/// an asynchronous kernel submission.
#[derive(Clone, Copy)]
pub struct Set {
    values: [Value; SCALARS],
    present: Mask,
    enabled: Mask,
}

pub struct Plan {
    options: Set,
    count: Limit<MAX_STREAM_OPTIONS>,
    first: Kind,
}

impl Plan {
    pub(crate) fn cursor(&self) -> (Limit<MAX_STREAM_OPTIONS>, kinds::Cursor<'_>) {
        (
            self.count,
            kinds::Cursor {
                options: &self.options,
                rest: self.options.present,
                next: self.first,
            },
        )
    }
}

/// Invalid allocation-free socket-option configuration.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Error {
    Buffer {
        actual: usize,
        maximum: usize,
    },
    Period {
        actual: time::Duration,
        maximum: time::Duration,
    },
    Retries {
        actual: u32,
        maximum: u32,
    },
}

impl Default for Set {
    fn default() -> Self {
        Self::EMPTY
    }
}

/// Result of submitting a strongly ordered socket-tuning plan.
pub enum Tuning<'d, P = pending::raw::Owner<'d, kind::Tuning>> {
    /// All options were applied synchronously.
    Applied(handles::Descriptor<'d>),
    /// The descriptor and its exact completion/cancellation authority remain
    /// indivisible until the operation resolves.
    Pending(P),
}

impl Set {
    /// Admits already-validated, structurally distinct stream options.
    pub fn new(
        recv: Option<Buffer>,
        send: Option<Buffer>,
        no_delay: Option<Switch>,
        alive: Option<Switch>,
        idle: Option<Period>,
        interval: Option<Period>,
        retries: Option<Retries>,
    ) -> Self {
        let mut set = Self::EMPTY;
        if let Some(value) = recv {
            set.set(Kind::RecvBuffer, value.value());
        }
        if let Some(value) = send {
            set.set(Kind::SendBuffer, value.value());
        }
        if let Some(value) = no_delay {
            set.set(Kind::NoDelay, value.value());
        }
        if let Some(value) = alive {
            set.set(Kind::KeepAlive, value.value());
        }
        if let Some(value) = idle {
            set.set(Kind::KeepAliveIdle, value.value());
        }
        if let Some(value) = interval {
            set.set(Kind::KeepAliveInterval, value.value());
        }
        if let Some(value) = retries {
            set.set(Kind::KeepAliveRetries, value.value());
        }
        set
    }

    pub const EMPTY: Self = Self {
        values: [Value::ZERO; SCALARS],
        present: Mask::EMPTY,
        enabled: Mask::EMPTY,
    };

    pub(super) fn no_delay(&self) -> Option<Value> {
        self.present
            .contains(Kind::NoDelay)
            .then(|| self.value(Kind::NoDelay))
    }

    pub(super) fn clear_delay(&mut self) {
        self.present.remove(Kind::NoDelay);
    }

    pub fn prepare(self) -> Option<Plan> {
        let (count, cursor) = self.non_empty()?;
        Some(Plan {
            count,
            first: cursor.next,
            options: Self {
                present: cursor.rest,
                ..self
            },
        })
    }

    pub(crate) fn non_empty(&self) -> Option<(Limit<MAX_STREAM_OPTIONS>, kinds::Cursor<'_>)> {
        let mut rest = self.present;
        let next = rest.pop_first()?;
        let count = Limit::from_len(self.present.len())?;
        Some((
            count,
            kinds::Cursor {
                options: self,
                rest,
                next,
            },
        ))
    }

    fn scalar(kind: Kind) -> Option<usize> {
        (kind as usize).checked_sub(FIRST_SCALAR)
    }

    fn value(&self, kind: Kind) -> Value {
        match Self::scalar(kind) {
            Some(index) => self.values[index],
            None => Value::from_enabled(self.enabled.contains(kind)),
        }
    }

    fn set(&mut self, kind: Kind, value: Value) {
        self.present.insert(kind);
        if let Some(index) = Self::scalar(kind) {
            self.values[index] = value;
        } else if !value.is_zero() {
            self.enabled.insert(kind);
        }
    }
}

impl TryFrom<usize> for Buffer {
    type Error = Error;

    fn try_from(actual: usize) -> Result<Self, Self::Error> {
        let maximum = i32::MAX as usize;
        if actual <= maximum {
            Ok(Self(Value::new(actual as i32)))
        } else {
            Err(Error::Buffer { actual, maximum })
        }
    }
}

impl TryFrom<time::Duration> for Period {
    type Error = Error;

    fn try_from(actual: time::Duration) -> Result<Self, Self::Error> {
        let maximum = time::Duration::from_secs(i32::MAX as u64);
        if actual.is_zero() || actual > maximum {
            return Err(Error::Period { actual, maximum });
        }
        let seconds = actual.as_secs() + u64::from(actual.subsec_nanos() != 0);
        Ok(Self(NonZero::<u32>::MIN.saturating_add(seconds as u32 - 1)))
    }
}

impl TryFrom<u32> for Retries {
    type Error = Error;

    fn try_from(actual: u32) -> Result<Self, Self::Error> {
        let maximum = i32::MAX as u32;
        if actual == 0 || actual > maximum {
            return Err(Error::Retries { actual, maximum });
        }
        Ok(Self(NonZero::<u32>::MIN.saturating_add(actual - 1)))
    }
}

const _: () = {
    assert!(mem::size_of::<Switch>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Switch>() == mem::align_of::<bool>());
    assert!(mem::size_of::<Buffer>() == mem::size_of::<Value>());
    assert!(mem::size_of::<Period>() == mem::size_of::<Value>());
    assert!(mem::size_of::<Retries>() == mem::size_of::<Value>());
    assert!(mem::size_of::<Option<Period>>() == mem::size_of::<Period>());
    assert!(mem::size_of::<Option<Retries>>() == mem::size_of::<Retries>());
    assert!(mem::size_of::<Set>() == 24);
};

impl<'d> Tuning<'d> {
    pub fn complete<'slot>(
        owner: slot::Occupied<'slot, pending::raw::Owner<'d, kind::Tuning>>,
        done: &Entry<flight::Complete<'d>, kind::Tuning, Result<u32, Errno>>,
    ) -> Completion<'slot, 'd, pending::raw::Owner<'d, kind::Tuning>, Result<(), Errno>> {
        let (fd, result) = pending::raw::Owner::complete(owner, done)?;
        Ok((fd, result.and(Ok(()))))
    }
}

impl<'d> From<(handles::Descriptor<'d>, driver::Invariant<'d>)> for Tuning<'d> {
    fn from((fd, _): (handles::Descriptor<'d>, driver::Invariant<'d>)) -> Self {
        Self::Applied(fd)
    }
}

impl<'d, P>
    From<(
        (handles::Descriptor<'d>, driver::Invariant<'d>),
        flight::Flight<'d, kind::Tuning>,
        P,
    )> for Tuning<'d, pending::raw::Owner<'d, kind::Tuning, P>>
{
    fn from(
        ((fd, _), flight, permit): (
            (handles::Descriptor<'d>, driver::Invariant<'d>),
            flight::Flight<'d, kind::Tuning>,
            P,
        ),
    ) -> Self {
        Self::Pending(pending::raw::Owner::new(fd, flight, permit))
    }
}
