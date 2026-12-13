use std::pin;

pub trait Sealed<D> {}

impl<D> Sealed<D> for D {}
impl<D> Sealed<D> for pin::Pin<&mut D> {}
