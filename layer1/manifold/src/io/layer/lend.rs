use crate::{desk, io::layer};

/// a host that has the desk of `U` at `I`, and the settings of its TLS `T`
pub trait Lend<'d, U: desk::Pool, T: layer::Client, I = ()>: desk::Lend<'d, U, I> {
    fn side(&self) -> Option<T::Side>;
}
