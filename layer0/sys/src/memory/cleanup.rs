use std::convert::Infallible;

use o3::mem::slot::Occupied;

/// Retained storage cleanup preserves its primary error across every retry.
pub trait Cleanup<P>: Sized {
    type Error;

    fn primary(&self) -> P;
    fn failure(&self) -> Self::Error;
    fn try_close<'p>(
        state: Occupied<'p, Self>,
        report: impl FnMut(Self::Error),
    ) -> Result<P, Occupied<'p, Self>>;
}

impl<P> Cleanup<P> for Infallible {
    type Error = P;

    fn primary(&self) -> P {
        match *self {}
    }

    fn failure(&self) -> P {
        match *self {}
    }

    fn try_close<'p>(
        state: Occupied<'p, Self>,
        _: impl FnMut(Self::Error),
    ) -> Result<P, Occupied<'p, Self>> {
        match *state {}
    }
}
