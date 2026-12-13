use std::{marker, pin};

use crate::{
    client::{Context, Provider},
    driver,
    topology::lending,
};

/// Owns two providers and issues their clients in the same lending scope.
/// Both pinned roots remain owned until their dependent application is released.
#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = crate, driver = 'd)]
pub struct Pair<'d, A: lending::Root<'d>, B, P> {
    #[dispatcher(state)]
    scope: marker::PhantomData<(driver::Reference<'d>, *const A::Provider, P)>,
    #[pin]
    #[app]
    first: A,
    #[pin]
    #[app]
    second: B,
}

impl<'d, A, B, P> lending::Resume<'d> for Pair<'d, A, B, P>
where
    A: lending::Root<'d> + lending::Resume<'d>,
    B: lending::Resume<'d>,
{
}

impl<'d, A: lending::Root<'d>, B> Pair<'d, A, B, ()> {
    pub const fn alongside(first: A, second: B) -> Self {
        Self {
            scope: marker::PhantomData,
            first,
            second,
        }
    }
}

impl<'d, A: lending::Root<'d>, B> lending::Root<'d> for Pair<'d, A, B, ()> {
    type Provider = A::Provider;

    fn provider(self: pin::Pin<&Self>) -> pin::Pin<&Self::Provider> {
        lending::Root::provider(self.project_ref().first)
    }
}

impl<'d, A: lending::Root<'d>, B: lending::Root<'d>> Pair<'d, A, B, *const B::Provider> {
    pub const fn new(first: A, second: B) -> Self {
        Self {
            scope: marker::PhantomData,
            first,
            second,
        }
    }
}

impl<'d, A: lending::Root<'d>, B: lending::Root<'d>> Provider<'d>
    for Pair<'d, A, B, *const B::Provider>
{
    type Client<'app>
        = (
        <A::Provider as Provider<'d>>::Client<'app>,
        <B::Provider as Provider<'d>>::Client<'app>,
    )
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (pair, _) = context.into_parts();
        let pair = pair.project_ref();
        (
            Provider::provide(Context::new(lending::Root::provider(pair.first))),
            Provider::provide(Context::new(lending::Root::provider(pair.second))),
        )
    }
}
