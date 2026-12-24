use crate::{ask, time};
use dope_manifold::desk;

pub(crate) mod note;
pub(crate) mod up;

/// how the answer to a question is read
pub trait Shape<U: desk::Pool>: Sized {
    type Up: ask::Up<U, Self, Self::Error>;
    type View<'l>;
    type Owned;
    type Error: From<U::Fault> + From<time::Elapsed> + From<ask::Full>;

    fn view<'l>(reply: U::Reply, bytes: &'l [u8]) -> Result<Self::View<'l>, Self::Error>;
    fn to_owned(view: Self::View<'_>) -> Result<Self::Owned, Self::Error>;

    /// whether the question has an effect and is seen through
    fn is_kept(&self) -> bool {
        true
    }

    /// the error when it may have taken effect
    fn open(&self, why: Option<U::Fault>) -> Self::Error {
        match why {
            Some(fault) => fault.into(),
            None => time::Elapsed { sent: true }.into(),
        }
    }

    /// called before the question is asked again
    fn again(&mut self) {}
}
