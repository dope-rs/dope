use dope_core::driver;

use crate::{
    client::{
        app::{
            self,
            failure::{self, Controlled, Observed},
        },
        attempt::{
            self, Issue as _,
            queue::{mailbox, storage},
        },
        conn::engine::{Link, Spec},
    },
    network::conn::event,
    service::{self, discover, sync},
};

pub(in crate::client) trait Fail<'w, 'd: 'w, P: Spec<'w, 'd>, M: failure::Mode> {
    fn fail(
        &mut self,
        app: &mut P::App,
        owner: attempt::Id<'d, P::Id>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    );
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>, R, I, const N: usize, F> Fail<'w, 'd, P, Controlled>
    for service::Pool<'d, P::Id, Link<'w, 'd, P>, R, I, N, F>
where
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Feedback,
{
    fn fail(
        &mut self,
        _: &mut P::App,
        owner: attempt::Id<'d, P::Id>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    ) {
        self.fail(owner, cause, driver.driver_ref().clock().now());
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>, R, I, const N: usize, F> Fail<'w, 'd, P, Observed>
    for service::Pool<'d, P::Id, Link<'w, 'd, P>, R, I, N, F>
where
    P::App: app::Failed<'w, 'd, P::Wire, P::Id>,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Feedback,
{
    fn fail(
        &mut self,
        app: &mut P::App,
        owner: attempt::Id<'d, P::Id>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    ) {
        self.fail(owner, cause, driver.driver_ref().clock().now());
        app::Failed::failed(
            app,
            self.reported(owner),
            attempt::ConnectFault::Transport(cause),
            driver,
        );
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>, C, O> Fail<'w, 'd, P, Observed>
    for &mailbox::Domain<'d, Link<'w, 'd, P>, C, O, P::Id>
where
    P::App: app::Failed<'w, 'd, P::Wire, P::Id, Self>,
{
    fn fail(
        &mut self,
        app: &mut P::App,
        owner: attempt::Id<'d, P::Id>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    ) {
        let (owner, cause) = match self.failed(owner) {
            Ok(attempt::Transition::Applied) => (owner, attempt::ConnectFault::Transport(cause)),
            Ok(attempt::Transition::Stale) => return,
            Err(error) if storage::is_stale(&error) => return,
            Err(error) => {
                let (owner, error) = storage::into_event(error);
                let cause = attempt::ConnectFault::Cleanup { cause, error };
                (owner, cause)
            }
        };
        app::Failed::failed(app, self.reported(owner), cause, driver);
    }
}
