use std::marker;

pub(crate) mod loan;
pub(crate) mod look;

pub struct Frame(marker::PhantomData<*mut ()>);
