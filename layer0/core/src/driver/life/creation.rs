use crate::{
    driver::{life::domain, storage},
    executor,
};

pub enum Error<S: storage::Build, I, F, R, Q = ()> {
    Create {
        cause: executor::Error,
        operation: (F, I, S),
    },
    Domain(domain::Error<domain::Rejected<S::Error, (I, F)>, R, Q>),
}

#[derive(Debug)]
pub enum Cause<'a, E> {
    Create(executor::Kind<'a>),
    Domain(domain::Cause<E>),
}

impl<S: storage::Build, I, F, R, Q> Error<S, I, F, R, Q> {
    pub fn cause(&self) -> Cause<'_, &S::Error> {
        match self {
            Self::Create { cause, .. } => Cause::Create(cause.kind()),
            Self::Domain(error) => {
                Cause::Domain(error.cause().map_storage(|rejected| &rejected.cause))
            }
        }
    }
}
