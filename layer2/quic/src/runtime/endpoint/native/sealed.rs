use crate::runtime::endpoint::Bundle;

pub trait Sealed {}

impl<H, A, M, T> Sealed for Bundle<H, A, M, T> {}
