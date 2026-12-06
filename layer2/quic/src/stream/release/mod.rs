//! Send-owner retirement committed after its queue budget release.

mod cause;
mod mode;

pub use cause::Cause;
pub use mode::Mode;

use std::{convert::Infallible, marker::PhantomData};

use o3::buffer::hold::evidence;

use crate::stream::send::admit::Source;

pub(crate) struct Bound<'a, I, E> {
    pub(crate) sink: &'a mut E,
    pub(crate) identity: I,
}

impl<'a, I: Copy, E: Sink<I>> Bound<'a, I, E> {
    pub(crate) fn new(sink: &'a mut E, identity: I) -> Self {
        Self { sink, identity }
    }

    pub(crate) fn notify(
        &mut self,
        proof: <E::Mode as evidence::Mode>::Projection,
        source: Source,
        cause: Cause,
    ) {
        if let Some(observer) = self.sink.receipts() {
            observer.release(self.identity, proof, source, cause);
        }
    }
}

pub trait Sink<I = ()> {
    type Mode: Mode;

    fn receipts(&mut self) -> Option<&mut impl Observer<I, Mode = Self::Mode>> {
        None::<&mut (Infallible, PhantomData<Self>)>
    }
}

pub trait Observer<I = ()> {
    type Mode: Mode;
    const ENABLED: bool = true;

    fn release(
        &mut self,
        owner: I,
        proof: <Self::Mode as evidence::Mode>::Projection,
        source: Source,
        cause: Cause,
    );
}

impl<I, S: Sink<I> + ?Sized> Observer<I> for (Infallible, PhantomData<S>) {
    type Mode = S::Mode;

    fn release(&mut self, _: I, _: <S::Mode as evidence::Mode>::Projection, _: Source, _: Cause) {
        match self.0 {}
    }
}

impl<I, O: Observer<I>> Sink<I> for O {
    type Mode = O::Mode;

    fn receipts(&mut self) -> Option<&mut impl Observer<I, Mode = Self::Mode>> {
        O::ENABLED.then_some(self)
    }
}

impl Sink for () {
    type Mode = evidence::Off;
}
