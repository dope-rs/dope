use crate::{
    io::{Close, Retry},
    memory::{self, buffer},
};

/// Payload ownership and exact completed-prefix projection for one receive ring.
pub trait Context: Close + memory::Context {
    type Error: Failure<Cleanup = Self::Cleanup>;
    type Cleanup: Retry + memory::Failure;

    fn new(layout: Self::Layout) -> Result<Self, Self::Error>;
}

/// Native ring entries and deferred publication, paired with one payload owner.
pub trait Producer: Close + Sized {
    type Layout: buffer::Receive;
    type Context: Context<Layout = Self::Layout>;
    type Error: Open<Context = Self::Context, Cleanup = <Self::Context as Context>::Cleanup>;

    fn new(context: &Self::Context) -> Result<Self, Self::Error>;
    fn flush(&mut self);
    fn layout(&self) -> Self::Layout;
}

/// The original mapping failure and any storage still requiring cleanup.
pub trait Failure {
    type Cleanup: Retry + memory::Failure;

    fn into_parts(self) -> (memory::Error, Option<Self::Cleanup>);
}

/// A failed producer allocation that can retire its paired payload owner.
pub trait Open: Failure {
    type Context: Context;

    fn close(self, context: Self::Context) -> <Self::Context as Context>::Error;
}
