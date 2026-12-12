//! Lazy civil epoch auth for QUIC token admission.

use std::mem;

use dope::runtime::civil;
use o3::base::time;

use o3::base::cell::region::Identity;

/// Lazy, linear epoch-clock auth for one receive operation.
#[must_use]
#[repr(transparent)]
pub struct Sample<S>(S);

impl<S> Sample<S> {
    pub const fn new(source: S) -> Self {
        Self(source)
    }
}

impl<S: civil::Source> Sample<S> {
    pub(crate) fn observe<'scope>(
        self,
        brand: Identity<'scope>,
    ) -> Result<Observed<'scope>, civil::Error> {
        let value = civil::Source::read(&self.0)?;
        Ok(Observed { value, brand })
    }
}

/// Unobserved production wall-clock auth.
pub const WALL_CLOCK: Sample<civil::System> = Sample::new(civil::System::NEW);

/// Epoch auth branded to the admission txn that observed it.
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct Observed<'scope> {
    value: time::Unix<time::Nanos>,
    brand: Identity<'scope>,
}

impl<'scope> Observed<'scope> {
    pub(crate) const fn unix_seconds(&self) -> u64 {
        self.value.floor_secs().ticks()
    }

    pub(crate) fn expire(
        &self,
        lifetime: time::Positive,
    ) -> Result<TokenExpiry<'scope>, time::Add> {
        let value = self.value.try_add(lifetime.get())?;
        Ok(TokenExpiry {
            value,
            _brand: self.brand,
        })
    }

    pub(crate) fn renew(&self, value: time::Unix<time::Nanos>) -> Option<TokenExpiry<'scope>> {
        (self.unix_seconds() < value.floor_secs().ticks()).then_some(TokenExpiry {
            value,
            _brand: self.brand,
        })
    }
}

/// A checked expiry derived from an observation in the same admission scope.
#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct TokenExpiry<'scope> {
    value: time::Unix<time::Nanos>,
    _brand: Identity<'scope>,
}

impl TokenExpiry<'_> {
    pub(crate) const fn unix_seconds(&self) -> u64 {
        self.value.floor_secs().ticks()
    }

    pub(crate) const fn instant(&self) -> time::Unix<time::Nanos> {
        self.value
    }
}

const _: () = {
    assert!(mem::size_of::<Sample<civil::System>>() == 0);
    assert!(!mem::needs_drop::<Sample<civil::System>>());
    assert!(mem::size_of::<time::Unix<time::Nanos>>() == mem::size_of::<u64>());
    assert!(mem::align_of::<time::Unix<time::Nanos>>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Observed<'static>>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Observed<'static>>() == mem::align_of::<u64>());
    assert!(mem::size_of::<TokenExpiry<'static>>() == mem::size_of::<u64>());
    assert!(mem::align_of::<TokenExpiry<'static>>() == mem::align_of::<u64>());
};
