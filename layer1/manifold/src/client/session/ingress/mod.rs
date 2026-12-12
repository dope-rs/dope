use std::{mem::size_of, num};

use dope_core::driver::route::Identity;
use hold::limits;
use o3::{
    buffer::{hold, resident},
    depot::capacity,
};

/// Sealed ownership policies for ingress retention sources.
pub mod origin;

/// Exact external resident authority used by ingress retention.
#[repr(transparent)]
pub struct Admit<'d, P: resident::Payer>(resident::Budget<'d, P>);

impl<P: resident::Payer> Copy for Admit<'_, P> {}

impl<P: resident::Payer> Clone for Admit<'_, P> {
    fn clone(&self) -> Self {
        *self
    }
}

/// No shared ingress owner.
#[derive(Clone, Copy)]
pub struct None;

/// In-process shared ingress owners which acquire their own resident authority
/// when output escapes incremental staging.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Local(capacity::Count);

/// Externally budgeted shared ingress owners.
pub struct In<'d, P: resident::Payer> {
    admit: Admit<'d, P>,
    owners: Local,
}

impl<P: resident::Payer> Copy for In<'_, P> {}

impl<P: resident::Payer> Clone for In<'_, P> {
    fn clone(&self) -> Self {
        *self
    }
}

/// Byte capacity retained for session ingress output.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Bytes(usize);

/// Shared warm-buffer count bounded by the configured owner count.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Buffers(capacity::Count);

/// A statically proven ingress retention source.
pub trait Source<'d, ID: Identity>: Copy + origin::Seal {
    /// Resident authority policy carried by this source.
    type Authority: origin::Policy;

    const TRACK: bool;
    fn select(
        self,
        retained: Bytes,
    ) -> (
        Bytes,
        Local,
        <Self::Authority as origin::Policy>::Input<'d, ID::Path>,
    );
}

/// Retained-output bytes coupled to their statically proven source.
#[derive(Clone, Copy)]
pub struct Plan<S> {
    retained: Bytes,
    source: S,
}

impl<'d, P: resident::Payer> Admit<'d, P> {
    /// Wraps externally supplied resident authority.
    pub const fn new(budget: resident::Budget<'d, P>) -> Self {
        Self(budget)
    }

    pub fn capacity(self) -> Bytes {
        Bytes::new(self.0.capacity())
    }
}

impl<'d, ID: Identity> Source<'d, ID> for None {
    type Authority = origin::Local;
    const TRACK: bool = false;

    fn select(self, retained: Bytes) -> (Bytes, Local, ()) {
        (retained, Local::new(capacity::Count::EMPTY), ())
    }
}

impl origin::Seal for None {}

impl Local {
    pub const fn new(owners: capacity::Count) -> Self {
        Self(owners)
    }

    pub fn shared(self, retained: Bytes, warm: num::NonZero<u32>) -> Buffers {
        if self.0.get() == 0 {
            return Buffers::EMPTY;
        }
        let count = retained.0 / warm.get() as usize;
        Buffers(capacity::Count::new(count.min(self.0.get()) as u32))
    }
}

impl<'d, ID: Identity> Source<'d, ID> for Local {
    type Authority = origin::Local;
    const TRACK: bool = true;

    fn select(self, retained: Bytes) -> (Bytes, Local, ()) {
        (retained, self, ())
    }
}

impl origin::Seal for Local {}

impl<'d, P: resident::Payer> In<'d, P> {
    pub const fn new(admit: Admit<'d, P>, owners: capacity::Count) -> Self {
        Self {
            admit,
            owners: Local::new(owners),
        }
    }
}

impl<'d, ID: Identity> Source<'d, ID> for In<'d, ID::Path> {
    type Authority = origin::External;
    const TRACK: bool = true;

    fn select(self, _: Bytes) -> (Bytes, Local, Admit<'d, ID::Path>) {
        (self.admit.capacity(), self.owners, self.admit)
    }
}

impl<P: resident::Payer> origin::Seal for In<'_, P> {}

impl Plan<None> {
    pub const fn none() -> Self {
        Self {
            retained: Bytes::EMPTY,
            source: None,
        }
    }
}

impl Plan<Local> {
    pub const fn local(retained: Bytes, owners: capacity::Count) -> Self {
        Self {
            retained,
            source: Local::new(owners),
        }
    }
}

impl<'d, P: resident::Payer> Plan<In<'d, P>> {
    pub const fn external(admit: Admit<'d, P>, owners: capacity::Count) -> Self {
        Self {
            retained: Bytes::EMPTY,
            source: In::new(admit, owners),
        }
    }
}

impl<S> Plan<S> {
    pub(super) fn prepare<'d, ID: Identity>(
        self,
        warm: Option<num::NonZero<u32>>,
    ) -> (
        Bytes,
        Buffers,
        <S::Authority as origin::Policy>::Input<'d, ID::Path>,
    )
    where
        S: Source<'d, ID>,
    {
        let (bytes, local, input) = self.source.select(self.retained);
        let buffers = warm.map_or(Buffers::EMPTY, |warm| local.shared(bytes, warm));
        (bytes, buffers, input)
    }
}

impl Bytes {
    pub const EMPTY: Self = Self(0);

    pub const fn new(bytes: usize) -> Self {
        Self(bytes)
    }

    pub const fn from_limit(limit: limits::Bound) -> Self {
        Self(limit.bytes())
    }

    pub(in crate::client::session) const fn into_raw(self) -> usize {
        self.0
    }
}

impl Buffers {
    pub const EMPTY: Self = Self(capacity::Count::EMPTY);

    pub const fn get(self) -> usize {
        self.0.get()
    }
}

const _: () =
    assert!(size_of::<Admit<'static, ()>>() == size_of::<resident::Budget<'static, ()>>());
const _: () = assert!(size_of::<None>() == 0);
const _: () = assert!(size_of::<Local>() == size_of::<capacity::Count>());
const _: () = assert!(size_of::<Plan<None>>() == size_of::<usize>());
