use std::{convert::Infallible, marker::PhantomData, rc::Rc};

use crate::common::poll::Yield;
use engine::core::{
    driver::{route, settings},
    executor,
};
use fibers::fiber_fn;
use fibers::task::{Fiber, Ready};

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

#[fiber_fn('d, fibers)]
impl Dummy {
    pub async fn borrowed<'a, 'd>(value: &'a Rc<()>) -> &'a Rc<()> {
        Yield::new().await;
        value
    }

    pub async fn attributed<'d>() {}
}

pub struct Scoped<'app, 'd: 'app> {
    pub value: &'app str,
    pub driver: PhantomData<fn(&'d ()) -> &'d ()>,
}

#[fiber_fn('d, fibers)]
impl<'d> Scoped<'_, 'd> {
    pub async fn ready(&self) -> &str {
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

impl executor::Observer<'_> for Dummy {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<route::KeyTag<0>>();
}
