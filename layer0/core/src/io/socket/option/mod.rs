use dope_sys::io::reactor::event::kind;
use o3::depot::array::{Index, bits};
use o3::depot::capacity::Limit;
use std::{mem, num::NonZero, time};

use dope_sys::io::socket::option::{Kind, Value};

use crate::{
    Errno,
    driver::{self, retained::flight},
    io::event::Entry,
    io::{fd::handles, socket::pending},
};

mod kinds;

/// Maximum number of distinct options represented by a stream-option set.
pub(crate) const MAX_STREAM_OPTIONS: usize = Kind::COUNT;

type Mask = bits::Set<Index<MAX_STREAM_OPTIONS>, MAX_STREAM_OPTIONS>;
const SCALARS: usize = MAX_STREAM_OPTIONS - Kind::RECV_BUFFER.bit_index().index();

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
pub enum Tuning<'d> {
    /// All options were applied synchronously.
    Applied(handles::Descriptor<'d>),
    /// The descriptor and its exact completion/cancellation authority remain
    /// indivisible until the operation resolves.
    Pending(pending::Owner<'d, kind::Tuning>),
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
            set.set(Kind::RECV_BUFFER, value.value());
        }
        if let Some(value) = send {
            set.set(Kind::SEND_BUFFER, value.value());
        }
        if let Some(value) = no_delay {
            set.set(Kind::NO_DELAY, value.value());
        }
        if let Some(value) = alive {
            set.set(Kind::KEEP_ALIVE, value.value());
        }
        if let Some(value) = idle {
            set.set(Kind::KEEP_ALIVE_IDLE, value.value());
        }
        if let Some(value) = interval {
            set.set(Kind::KEEP_ALIVE_INTERVAL, value.value());
        }
        if let Some(value) = retries {
            set.set(Kind::KEEP_ALIVE_RETRIES, value.value());
        }
        set
    }

    pub const EMPTY: Self = Self {
        values: [Value::ZERO; SCALARS],
        present: Mask::EMPTY,
        enabled: Mask::EMPTY,
    };

    pub(super) fn no_delay(&self) -> Option<Value> {
        if self.present.contains(Kind::NO_DELAY.bit_index()) {
            Some(self.value(Kind::NO_DELAY))
        } else {
            None
        }
    }

    pub(super) fn clear_delay(&mut self) {
        self.present.remove(Kind::NO_DELAY.bit_index());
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
        let (next, rest, count) = Limit::take_first(self.present)?;
        Some((
            count,
            kinds::Cursor {
                options: self,
                rest,
                next: next.into(),
            },
        ))
    }

    fn scalar(kind: Kind) -> Option<Index<SCALARS>> {
        kind.bit_index().previous::<{ SCALARS + 1 }>()?.previous()
    }

    fn value(&self, kind: Kind) -> Value {
        match Self::scalar(kind) {
            Some(index) => *index.get(&self.values),
            None => Value::from_enabled(self.enabled.contains(kind.bit_index())),
        }
    }

    fn set(&mut self, kind: Kind, value: Value) {
        self.present.insert(kind.bit_index());
        if let Some(index) = Self::scalar(kind) {
            *index.get_mut(&mut self.values) = value;
        } else if !value.is_zero() {
            self.enabled.insert(kind.bit_index());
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
    pub fn complete(
        owner: pending::Owner<'d, kind::Tuning>,
        done: &Entry<'d, kind::Tuning, Result<u32, Errno>>,
    ) -> super::Completion<'d, kind::Tuning, Result<(), Errno>> {
        let (fd, result) = owner.complete(done)?;
        Ok((fd, result.and(Ok(()))))
    }
}

impl<'d> From<(handles::Descriptor<'d>, driver::Invariant<'d>)> for Tuning<'d> {
    fn from((fd, _): (handles::Descriptor<'d>, driver::Invariant<'d>)) -> Self {
        Self::Applied(fd)
    }
}

impl<'d>
    From<(
        (handles::Descriptor<'d>, driver::Invariant<'d>),
        flight::Flight<'d, kind::Tuning>,
    )> for Tuning<'d>
{
    fn from(
        ((fd, _), flight): (
            (handles::Descriptor<'d>, driver::Invariant<'d>),
            flight::Flight<'d, kind::Tuning>,
        ),
    ) -> Self {
        Self::Pending(pending::Owner::new(fd, flight))
    }
}
