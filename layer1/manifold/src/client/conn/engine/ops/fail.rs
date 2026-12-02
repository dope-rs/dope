use crate::network::{connection::event, wire};
use app::failure::{self, Controlled, Observed};
use dope_core::driver::{self, route::Identity};

use crate::{
    client::{
        app,
        attempt::{self, queue},
    },
    service::{self, discover, sync},
};

pub(in crate::client) trait Fail<'w, 'd: 'w, W, ID: Identity, A, S, T>:
    failure::Mode + Sized
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID, Failure = Self>,
    S: attempt::Control<'d, T, ID>,
    T: dope_net::Transport,
{
    fn fail(
        ctrl: &mut S,
        app: &mut A,
        owner: attempt::Id<'d, ID>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    );
}

impl<'w, 'd: 'w, W, ID: Identity + 'd, A, T, R, I, const N: usize, F>
    Fail<'w, 'd, W, ID, A, service::Pool<'d, ID, T, R, I, N, F>, T> for Controlled
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID, Failure = Self>,
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Feedback,
{
    fn fail(
        ctrl: &mut service::Pool<'d, ID, T, R, I, N, F>,
        _: &mut A,
        owner: attempt::Id<'d, ID>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    ) {
        let now = driver.driver_ref().clock().now();
        ctrl.fail(owner, cause, now);
    }
}

impl<'w, 'd: 'w, W, ID: Identity + 'd, A, T, R, I, const N: usize, F>
    Fail<'w, 'd, W, ID, A, service::Pool<'d, ID, T, R, I, N, F>, T> for Observed
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID, Failure = Self> + app::Failed<'w, 'd, W, ID>,
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Feedback,
{
    fn fail(
        ctrl: &mut service::Pool<'d, ID, T, R, I, N, F>,
        app: &mut A,
        owner: attempt::Id<'d, ID>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    ) {
        let now = driver.driver_ref().clock().now();
        ctrl.fail(owner, cause, now);
        app::Failed::failed(
            app,
            attempt::Completion::reported(owner, ctrl),
            attempt::ConnectFault::Transport(cause),
            driver,
        );
    }
}

impl<'source, 'w, 'd: 'w, W, ID: Identity + 'd, A, T, C, O>
    Fail<'w, 'd, W, ID, A, &'source queue::mailbox::Domain<'d, T, C, O, ID>, T> for Observed
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID, Failure = Self>
        + app::Failed<'w, 'd, W, ID, &'source queue::mailbox::Domain<'d, T, C, O, ID>>,
    T: dope_net::Transport,
{
    fn fail(
        ctrl: &mut &'source queue::mailbox::Domain<'d, T, C, O, ID>,
        app: &mut A,
        owner: attempt::Id<'d, ID>,
        cause: event::ConnectError,
        driver: &mut driver::Local<'d>,
    ) {
        let (owner, cause) = match ctrl.failed(owner) {
            Ok(attempt::Transition::Applied) => (owner, attempt::ConnectFault::Transport(cause)),
            Ok(attempt::Transition::Stale) => return,
            Err(error) if error.is_stale() => return,
            Err(error) => {
                let (owner, error) = error.into_event();
                let cause = attempt::ConnectFault::Cleanup { cause, error };
                (owner, cause)
            }
        };
        app::Failed::failed(
            app,
            attempt::Completion::reported(owner, ctrl),
            cause,
            driver,
        );
    }
}
