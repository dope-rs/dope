use dope_core::driver::result;

pub(crate) enum Attempt<R, E> {
    Submitted(R),
    Deferred(Deferred),
    Failed(Failure<E>),
}

#[derive(Debug)]
pub enum Failure<E> {
    IdentityExhausted,
    Submission(result::SubmitError),
    Wire(E),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exhaustion {
    Identity,
    Submission(result::SubmitError),
}

impl<E> From<Exhaustion> for Failure<E> {
    fn from(error: Exhaustion) -> Self {
        match error {
            Exhaustion::Identity => Self::IdentityExhausted,
            Exhaustion::Submission(error) => Self::Submission(error),
        }
    }
}

impl<E> Failure<E> {
    pub fn into_wire(self) -> Result<E, Exhaustion> {
        match self {
            Self::IdentityExhausted => Err(Exhaustion::Identity),
            Self::Submission(error) => Err(Exhaustion::Submission(error)),
            Self::Wire(cause) => Ok(cause),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Deferred {
    Capacity,
    WireBackpressure,
    Submission(result::SubmitError),
}
