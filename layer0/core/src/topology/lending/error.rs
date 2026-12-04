use std::convert::Infallible;

use crate::executor::session;

/// Construction and execution failures retain their exact original causes.
#[derive(Debug)]
pub enum Error<E, T, X = Infallible> {
    Build(E),
    Run(session::Error<T, X>),
}
