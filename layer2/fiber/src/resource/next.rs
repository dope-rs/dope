use std::marker;

/// the index behind `I`
pub struct Next<I>(marker::PhantomData<I>);
