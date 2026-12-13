use crate::{store::change, table::change::Slots};

pub trait Bound {}

impl<T, const N: usize> Bound for [T; N] {}
impl<S: Slots> Bound for change::Tail<'_, S> {}
impl<S: Slots> Bound for change::Batch<'_, S> {}
