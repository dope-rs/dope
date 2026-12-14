use crate::conn::output::control::owner::MAX;
use std::marker;

use o3::depot::arena::slab::key;

#[repr(transparent)]
pub(in crate::conn) struct Key<Kind> {
    inner: key::Parts<MAX>,
    kind: marker::PhantomData<fn() -> Kind>,
}

impl<Kind> Key<Kind> {
    pub(in crate::conn::output::control) const fn new(inner: key::Parts<MAX>) -> Self {
        Self {
            inner,
            kind: marker::PhantomData,
        }
    }

    pub(in crate::conn::output::control) const fn inner(self) -> key::Parts<MAX> {
        self.inner
    }
}

impl<Kind> Clone for Key<Kind> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Kind> Copy for Key<Kind> {}

impl<Kind> PartialEq for Key<Kind> {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

impl<Kind> Eq for Key<Kind> {}
