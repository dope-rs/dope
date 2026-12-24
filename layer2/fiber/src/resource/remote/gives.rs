use crate::{ask, resource};
use dope_manifold::{desk, io::layer};

/// what a host lends of a part to those who ask for a `P`
pub trait Gives<'d, P> {
    fn give(self) -> &'d P;
}

impl<'d, P> Gives<'d, P> for &'d P {
    fn give(self) -> &'d P {
        self
    }
}

impl<'d, U: desk::Pool, T: layer::Client> Gives<'d, ask::Port<'d, U>>
    for &'d resource::Far<'d, U, T>
{
    fn give(self) -> &'d ask::Port<'d, U> {
        &self.port
    }
}
