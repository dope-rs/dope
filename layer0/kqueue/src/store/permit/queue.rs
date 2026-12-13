use std::{convert, marker};

use dope_sys::table::permit;
use o3::{
    alloc,
    base::num::Step,
    depot::{self, queue::resident::fifo::State},
};

/// Uninhabited receive authority with no registration storage.
/// Generation and index domains stay invariant without owning either.
pub struct Queue<G, I>(marker::PhantomData<fn(&mut (G, I))>);

impl<G: Step, I: depot::raw::Compact> permit::Queue for Queue<G, I> {
    type Generation = G;
    type Index = I;
    type Capability = convert::Infallible;

    fn try_acquire() -> Result<Self::Capability, permit::Absent> {
        Err(permit::Absent)
    }

    fn arm(&self, permit: &Self::Capability, _: I, _: G) -> Result<(), State> {
        match *permit {}
    }

    fn cancel(&self, permit: &Self::Capability, _: I, _: G) -> State {
        match *permit {}
    }

    fn take(&self, permit: &Self::Capability, _: I, _: G) -> State {
        match *permit {}
    }

    fn grant_one(&self, permit: &Self::Capability) -> Option<(I, G)> {
        match *permit {}
    }
}

impl<G: Step, I: depot::raw::Compact> permit::Create for Queue<G, I> {
    fn try_new(_: usize) -> Result<Self, alloc::Error> {
        Ok(Self(marker::PhantomData))
    }
}
