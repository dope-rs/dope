use crate::driver::{life::domain, result};

/// Failure to construct an executor and its optional shutdown source.
pub enum Error {
    Driver(result::CreateError),
    Shutdown(domain::Register),
}

impl Error {
    pub fn kind(&self) -> super::Kind<'_> {
        match self {
            Self::Driver(error) => super::Kind::Driver(error.kind()),
            Self::Shutdown(error) => super::Kind::Shutdown(error),
        }
    }
}

impl From<result::CreateError> for Error {
    fn from(error: result::CreateError) -> Self {
        Self::Driver(error)
    }
}

impl From<domain::Register> for Error {
    fn from(error: domain::Register) -> Self {
        Self::Shutdown(error)
    }
}
