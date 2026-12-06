use std::{convert::Infallible, marker::PhantomData, rc::Rc};

use dope_test::fibers::Yield;
use engine::core::executor::task::{Fiber, Ready};
use engine::core::{
    driver::{route, settings},
    executor,
};

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct App {
    #[pin]
    #[app]
    pub dummy: Dummy,
}

pub struct Dummy;

pub struct Ranking;

#[fibers::fiber_fn('d, crate = ::fibers)]
pub(crate) async fn borrowed<'a, 'd>(value: &'a Rc<()>) -> &'a Rc<()> {
    Yield::new().await;
    value
}

pub struct Scoped<'app, 'd: 'app> {
    pub value: &'app str,
    pub driver: PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'app, 'd: 'app> Scoped<'app, 'd> {
    #[fibers::fiber_fn('d, crate = ::fibers)]
    pub async fn ready<'a>(&'a self) -> &'a str {
        Ready::new(self.value).await
    }
}

impl Ranking {
    pub fn rank<'d>(
        &self,
        user: Vec<u8>,
    ) -> impl Fiber<'d, Output = Result<Option<usize>, ()>> + use<'d> {
        Ready::new(Ok(Some(user.len())))
    }
}

impl<'d> executor::raw::Layout<'d> for Dummy {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: Dummy has no installed native owner or lifecycle operation.
unsafe impl<'d> executor::raw::App<'d> for Dummy {
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
}
