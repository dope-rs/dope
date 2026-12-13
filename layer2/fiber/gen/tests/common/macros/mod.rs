mod budget;
mod counts;
pub mod fairness;
mod text;

use std::marker::PhantomPinned;

pub use counts::Counts;
pub use text::Text;

pub struct Field<T, const ID: u8>(pub T, pub PhantomPinned);

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Optional<T> {
    #[pin]
    #[app(optional)]
    pub optional: Option<Field<T, 3>>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Dispatcher<T> {
    #[pin]
    #[app]
    a: Field<T, 3>,
    #[pin]
    #[app]
    b: Field<T, 0>,
    #[pin]
    #[app]
    c: Field<T, 1>,
}

impl<T> Dispatcher<T> {
    pub fn new([a, b, c]: [T; 3]) -> Self {
        Self {
            a: Field(a, PhantomPinned),
            b: Field(b, PhantomPinned),
            c: Field(c, PhantomPinned),
        }
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Forward<T> {
    #[pin]
    #[app]
    pub inner: T,
}
