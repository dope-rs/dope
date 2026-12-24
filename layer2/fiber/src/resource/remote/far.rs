use crate::ask;
use dope_manifold::{desk, io::layer};

/// what a worker has of a server: the desk of its pool, and the settings of its TLS
pub struct Far<'d, U: desk::Pool, T: layer::Client> {
    pub(crate) port: ask::Port<'d, U>,
    pub(crate) side: Option<T::Side>,
}
