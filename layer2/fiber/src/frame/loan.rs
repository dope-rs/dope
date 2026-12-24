use std::marker;

#[derive(Clone, Copy)]
pub struct Loan<'l>(marker::PhantomData<&'l mut crate::Frame>);

impl Loan<'_> {
    pub(crate) const HERE: Self = Self(marker::PhantomData);
}
