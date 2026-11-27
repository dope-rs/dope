use crate::executor::session;

/// Construction and execution failures retain their exact original causes.
#[derive(Debug)]
pub enum Error<'report, E, T, X = std::convert::Infallible> {
    Build(E),
    Run(session::Error<'report, T, X>),
}
