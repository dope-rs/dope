use dope_core::driver::{self, route::Identity, schedule::clock};

use crate::{
    client::{
        app,
        attempt::{
            self, mode,
            queue::{mailbox, storage},
        },
        close, deadline,
    },
    network::wire,
    service::{self, discover, sync},
};

pub(in crate::client) trait Finalize<'w, 'd: 'w, W, ID: Identity, A, S, T>
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID>,
    S: attempt::Control<'d, T, ID>,
    T: dope_net::Transport,
{
    type Time;

    fn prepare(
        ctrl: &mut S,
        app: &mut A,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> Self::Time;

    fn retry(
        ctrl: &mut S,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        time: Self::Time,
    ) -> Result<(), S::Error>;
}

impl<'source, 'w, 'd: 'w, W, ID: Identity, A, T, C, O>
    Finalize<'w, 'd, W, ID, A, &'source mailbox::Domain<'d, T, C, O, ID>, T> for mode::Local
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID>
        + app::Failed<'w, 'd, W, ID, &'source mailbox::Domain<'d, T, C, O, ID>>,
    T: dope_net::Transport,
{
    type Time = ();

    fn prepare(
        ctrl: &mut &'source mailbox::Domain<'d, T, C, O, ID>,
        app: &mut A,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> Self::Time {
        let cause = match reason {
            close::Reason::Timeout(deadline::Kind::Connect) => {
                attempt::ConnectFault::ConnectTimeout
            }
            close::Reason::Local(close::LocalOrigin::RuntimeShutdown) => {
                attempt::ConnectFault::RuntimeShutdown
            }
            _ => return,
        };
        match ctrl.close(owner) {
            Ok(Some(receipt)) => app.failed(receipt, cause, driver),
            Ok(None) => {}
            Err(error) => <storage::Error<attempt::Tag<'d, ID>> as attempt::Report<
                'w,
                'd,
                W,
                ID,
                A,
                &'source mailbox::Domain<'d, T, C, O, ID>,
            >>::retire(
                error,
                attempt::Completion::reported(owner, ctrl),
                app,
                driver,
            ),
        }
    }

    fn retry(
        ctrl: &mut &'source mailbox::Domain<'d, T, C, O, ID>,
        owner: attempt::Id<'d, ID>,
        _: close::Reason,
        _: (),
    ) -> Result<(), storage::Error<attempt::Tag<'d, ID>>> {
        ctrl.disconnect(owner)
    }
}

impl<'w, 'd: 'w, W, ID: Identity, A, T, R, I, const N: usize, F>
    Finalize<'w, 'd, W, ID, A, service::Pool<'d, ID, T, R, I, N, F>, T> for mode::Service
where
    W: wire::Spec + 'd,
    A: app::Application<'w, 'd, W, ID>,
    T: dope_net::Transport,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Feedback,
{
    type Time = clock::Clock<'d, 'd>;

    fn prepare(
        _: &mut service::Pool<'d, ID, T, R, I, N, F>,
        _: &mut A,
        _: attempt::Id<'d, ID>,
        _: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> Self::Time {
        driver.driver_ref().clock()
    }

    fn retry(
        ctrl: &mut service::Pool<'d, ID, T, R, I, N, F>,
        owner: attempt::Id<'d, ID>,
        reason: close::Reason,
        time: Self::Time,
    ) -> Result<(), <service::Pool<'d, ID, T, R, I, N, F> as attempt::Control<'d, T, ID>>::Error>
    {
        ctrl.disconnect(owner, reason, time.now());
        Ok(())
    }
}
