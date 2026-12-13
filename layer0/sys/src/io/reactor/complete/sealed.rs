use crate::table::token::Encoded;

pub trait Sealed {}

impl<C> Sealed for Encoded<C> {}
impl Sealed for u64 {}
