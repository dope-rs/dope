use std::convert;

use dope_core::{driver, driver::route::Identity};

use crate::client::{
    app,
    attempt::{self, queue::storage},
};
use crate::network::wire;

pub(crate) trait Report<'w, 'd: 'w, W, ID: Identity, A, R = ()> {
    fn report(
        self,
        key: attempt::Completion<'_, 'd, ID, R>,
        app: &mut A,
        driver: &mut driver::Local<'d>,
    );
    fn retire(
        self,
        key: attempt::Completion<'_, 'd, ID, R>,
        app: &mut A,
        driver: &mut driver::Local<'d>,
    );
}

impl<'w, 'd: 'w, W, ID: Identity, A, R> Report<'w, 'd, W, ID, A, R> for convert::Infallible {
    fn report(self, _: attempt::Completion<'_, 'd, ID, R>, _: &mut A, _: &mut driver::Local<'d>) {
        match self {}
    }

    fn retire(self, _: attempt::Completion<'_, 'd, ID, R>, _: &mut A, _: &mut driver::Local<'d>) {
        match self {}
    }
}

impl<'w, 'd: 'w, W, ID: Identity + 'd, A, R> Report<'w, 'd, W, ID, A, R>
    for storage::Error<attempt::Tag<'d, ID>>
where
    W: wire::Spec + 'd,
    A: app::Failed<'w, 'd, W, ID, R>,
{
    fn report(
        self,
        key: attempt::Completion<'_, 'd, ID, R>,
        app: &mut A,
        driver: &mut driver::Local<'d>,
    ) {
        let (id, cause) = self.into_event();
        let key = attempt::Completion { key: id, ..key };
        app.failed(key, attempt::ConnectFault::Attempt(cause), driver);
    }

    fn retire(
        self,
        key: attempt::Completion<'_, 'd, ID, R>,
        app: &mut A,
        driver: &mut driver::Local<'d>,
    ) {
        if !self.is_stale() {
            <Self as Report<'w, 'd, W, ID, A, R>>::report(self, key, app, driver);
        }
    }
}
