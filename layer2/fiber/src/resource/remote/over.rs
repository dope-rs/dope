use crate::resource;
use dope_manifold::io::layer;
use std::{marker, ops};

/// the pool `R` over the TLS of `T`, as in `Over<redis::Database, dope_tls::Rustls>`; `R` alone speaks in the clear
///
/// ```
/// use dope_fiber::resource::{Over, Remote};
/// use dope_manifold::io::layer;
///
/// fn ask<R: Remote>(_: R) {}
///
/// // it has the methods of its pool, and who takes a pool is given `*secret`
/// fn both<R: Remote, T: layer::Client>(clear: R, secret: Over<R, T>) {
///     ask(clear);
///     ask(*secret);
/// }
/// ```
pub struct Over<R: resource::Remote, T: layer::Client>(R, marker::PhantomData<fn() -> T>);

impl<R: resource::Remote, T: layer::Client> Over<R, T> {
    pub(super) const fn new(pool: R) -> Self {
        Self(pool, marker::PhantomData)
    }
}

impl<R: resource::Remote, T: layer::Client> ops::Deref for Over<R, T> {
    type Target = R;

    fn deref(&self) -> &R {
        &self.0
    }
}

impl<R: resource::Remote, T: layer::Client> Clone for Over<R, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R: resource::Remote, T: layer::Client> Copy for Over<R, T> {}
