mod budget;
pub mod counter;
pub mod fairness;
mod text;

pub use budget::Budget;
use counter::Counter;
use engine::core::driver::route::KeyTag;
pub use text::Text;

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Optional {
    #[pin]
    #[app(optional)]
    pub optional: Option<Counter<KeyTag<3>>>,
}

#[pin_project::pin_project]
#[derive(engine::Application, Default)]
#[dispatcher(crate = ::engine)]
pub struct Dispatcher {
    #[pin]
    #[app]
    pub a: Counter<KeyTag<3>>,
    #[pin]
    #[app]
    pub b: Counter<KeyTag<0>>,
    #[pin]
    #[app]
    pub c: Counter<KeyTag<1>>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Metered {
    #[pin]
    #[app]
    pub a: Budget<KeyTag<3>>,
    #[pin]
    #[app]
    pub b: Budget<KeyTag<0>>,
    #[pin]
    #[app]
    pub c: Budget<KeyTag<1>>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Forward {
    #[pin]
    #[app]
    pub inner: Counter<KeyTag<6>>,
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Nested {
    #[pin]
    #[app]
    pub inner: Forward,
}
