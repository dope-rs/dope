use std::{ops, pin};

use o3::base::cell::region;

/// Exclusive access carrying the original storage's invariant identity proof.
#[pin_project::pin_project]
pub struct Scope<'s, S> {
    #[pin]
    pub(in crate::task::storage) source: S,
    pub(in crate::task::storage) proof: region::Identity<'s>,
}

impl<'s, S> Scope<'s, S> {
    pub fn new(source: S, token: region::Token<region::Identity<'s>>) -> Self {
        Self {
            source,
            proof: token.proof(),
        }
    }

    pub fn reborrow(self: pin::Pin<&mut Self>) -> Scope<'s, pin::Pin<&mut S>> {
        let this = self.project();
        Scope {
            source: this.source,
            proof: *this.proof,
        }
    }

    pub fn as_pin_ref(self: pin::Pin<&Self>) -> pin::Pin<&S> {
        self.project_ref().source
    }
}

impl<S: Unpin> Scope<'_, S> {
    pub fn as_mut(&mut self) -> pin::Pin<&mut Self> {
        pin::Pin::new(self)
    }

    pub fn as_ref(&self) -> pin::Pin<&Self> {
        pin::Pin::new(self)
    }
}

impl<S> ops::Deref for Scope<'_, S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.source
    }
}

pub(crate) mod caps;

pub mod fixed;
pub(crate) mod slots;
