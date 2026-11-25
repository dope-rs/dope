use attempt::Report as _;
use dope_core::driver::{self, route::Identity, schedule::clock};

use crate::{
    client::{
        app,
        attempt::{self, mode, queue},
        close, deadline,
    },
    service::{self, discover, sync},
};

pub(in crate::client) trait Finalize<'d, ID: Identity, A, S, T>
where
    A: app::Application<'d, ID>,
    S: attempt::Control<'d, T, ID>,
    T: dope_net::Transport,
{
    type Time;

    fn begin(
        _: &mut S,
        _: &mut A,
        _: attempt::Id<'d, ID>,
        _: close::Reason,
        _: &mut driver::Context<'_, 'd>,
    ) {}

    fn time(driver: &driver::Context<'_, 'd>) -> Self::Time;

    fn retry(
        controller: &mut S,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        time: Self::Time,
    ) -> Result<(), S::Error>;
}

impl<'source, 'd, ID: Identity, A, T>
    Finalize<'d, ID, A, queue::Control<'source, 'd, T, ID>, T> for mode::Local
where
    A: app::Application<'d, ID> + app::Failed<'d, ID>,
    T: dope_net::Transport,
{
    type Time = ();

    fn begin(
        controller: &mut queue::Control<'source, 'd, T, ID>,
        app: &mut A,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let cause = match reason {
            close::Reason::Timeout(deadline::Kind::Connect) => attempt::ConnectFault::ConnectTimeout,
            close::Reason::Local(close::LocalOrigin::RuntimeShutdown) => {
                attempt::ConnectFault::RuntimeShutdown
            }
            _ => return,
        };
        match controller.close(owner) {
            Ok(Some(receipt)) => app.failed(receipt, cause, driver),
            Ok(None) => {}
            Err(error) => {
                error.retire(attempt::Completion::reported(owner, controller), app, driver)
            }
        }
    }

    fn time(_: &driver::Context<'_, 'd>) {}

    fn retry(
        controller: &mut queue::Control<'source, 'd, T, ID>,
        owner: attempt::Id<'d, ID>,
        _: close::Reason,
        _: (),
    ) -> Result<(), queue::Lookup<'d, ID>> {
        controller.disconnect(owner)
    }
}

impl<'d, ID: Identity, A, T, R, I, const N: usize, F>
    Finalize<'d, ID, A, service::Pool<'d, ID, T, R, I, N, F>, T> for mode::Service
where
    A: app::Application<'d, ID>,
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Feedback,
{
    type Time = clock::Moment<'d>;

    fn time(driver: &driver::Context<'_, 'd>) -> Self::Time {
        driver.driver_ref().clock().now()
    }

    fn retry(
        controller: &mut service::Pool<'d, ID, T, R, I, N, F>,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        time: Self::Time,
    ) -> Result<(), <service::Pool<'d, ID, T, R, I, N, F> as attempt::Control<'d, T, ID>>::Error> {
        controller.disconnect(owner, reason, time);
        Ok(())
    }
}
