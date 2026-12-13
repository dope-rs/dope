use dope_core::driver::{self, schedule::clock};
use std::convert::Infallible;

use crate::{
    client::{
        AttemptError, app,
        attempt::{
            self, Issue as _,
            queue::{mailbox, storage},
        },
        close,
        conn::engine::{Link, Spec, ops::fail::Fail},
        deadline,
    },
    service::{self, discover, sync},
};

type Failure<'w, 'd, P> = <<P as Spec<'w, 'd>>::App as app::Application<
    'w,
    'd,
    <P as Spec<'w, 'd>>::Wire,
    <P as Spec<'w, 'd>>::Id,
>>::Failure;

pub(in crate::client) trait Finalize<'w, 'd: 'w, P: Spec<'w, 'd>>:
    attempt::Control<'d, Link<'w, 'd, P>, P::Id> + Fail<'w, 'd, P, Failure<'w, 'd, P>>
{
    type Time;

    fn prepare(
        &mut self,
        app: &mut P::App,
        owner: attempt::Id<'d, P::Id>,
        reason: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> Self::Time;

    fn retry(
        &mut self,
        owner: attempt::Id<'d, P::Id>,
        reason: close::Reason,
        time: Self::Time,
    ) -> Result<(), Self::Error>;

    fn report<const RETIRE: bool>(
        &self,
        error: Self::Error,
        app: &mut P::App,
        driver: &mut driver::Local<'d>,
    );
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>, C, O> Finalize<'w, 'd, P>
    for &mailbox::Domain<'d, Link<'w, 'd, P>, C, O, P::Id>
where
    P::App: app::Failed<'w, 'd, P::Wire, P::Id, Self>,
{
    type Time = ();

    fn prepare(
        &mut self,
        app: &mut P::App,
        owner: attempt::Id<'d, P::Id>,
        reason: close::Reason,
        driver: &mut driver::Local<'d>,
    ) {
        let cause = match reason {
            close::Reason::Timeout(deadline::Kind::Connect) => {
                attempt::ConnectFault::ConnectTimeout
            }
            close::Reason::Local(close::LocalOrigin::RuntimeShutdown) => {
                attempt::ConnectFault::RuntimeShutdown
            }
            _ => return,
        };
        match self.close(owner) {
            Ok(Some(receipt)) => app::Failed::failed(app, receipt, cause, driver),
            Ok(None) => {}
            Err(error) => <Self as Finalize<'w, 'd, P>>::report::<true>(self, error, app, driver),
        }
    }

    fn retry(
        &mut self,
        owner: attempt::Id<'d, P::Id>,
        _: close::Reason,
        _: (),
    ) -> Result<(), AttemptError<'d, P::Id>> {
        self.disconnect(owner)
    }

    fn report<const RETIRE: bool>(
        &self,
        error: AttemptError<'d, P::Id>,
        app: &mut P::App,
        driver: &mut driver::Local<'d>,
    ) {
        if RETIRE && storage::is_stale(&error) {
            return;
        }
        let (id, cause) = storage::into_event(error);
        app::Failed::failed(
            app,
            self.reported(id),
            attempt::ConnectFault::Attempt(cause),
            driver,
        );
    }
}

impl<'w, 'd: 'w, P: Spec<'w, 'd>, R, I, const N: usize, F> Finalize<'w, 'd, P>
    for service::Pool<'d, P::Id, Link<'w, 'd, P>, R, I, N, F>
where
    Self: Fail<'w, 'd, P, Failure<'w, 'd, P>>,
    R: sync::Policy,
    I: Eq,
    F: discover::Driver<'d>,
    F::Feedback: discover::Feedback,
{
    type Time = clock::Clock<'d, 'd>;

    fn prepare(
        &mut self,
        _: &mut P::App,
        _: attempt::Id<'d, P::Id>,
        _: close::Reason,
        driver: &mut driver::Local<'d>,
    ) -> Self::Time {
        driver.driver_ref().clock()
    }

    fn retry(
        &mut self,
        owner: attempt::Id<'d, P::Id>,
        reason: close::Reason,
        time: Self::Time,
    ) -> Result<(), Infallible> {
        self.disconnect(owner, reason, time.now());
        Ok(())
    }

    fn report<const RETIRE: bool>(
        &self,
        error: Infallible,
        _: &mut P::App,
        _: &mut driver::Local<'d>,
    ) {
        match error {}
    }
}
