use std::{convert, fmt};

/// told once, when every worker is ready
pub trait Notify {
    type Error: fmt::Display;

    fn ready(self) -> Result<(), Self::Error>;
}

impl Notify for () {
    type Error = convert::Infallible;

    fn ready(self) -> Result<(), Self::Error> {
        Ok(())
    }
}

impl<N: Notify> Notify for Option<N> {
    type Error = N::Error;

    fn ready(self) -> Result<(), N::Error> {
        self.map_or(Ok(()), N::ready)
    }
}
