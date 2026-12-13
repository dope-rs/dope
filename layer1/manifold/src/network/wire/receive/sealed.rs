use std::{array, option};

pub trait Sealed {}

impl<T> Sealed for option::IntoIter<T> {}
impl<T, const N: usize> Sealed for array::IntoIter<T, N> {}
