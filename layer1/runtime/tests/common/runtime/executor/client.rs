//! Runtime client integration coverage.

use std::{cell::Cell, convert::Infallible, pin::Pin, task::Poll, time::Duration};

use dope_core::driver::{
    route::KeyTag,
    schedule::{self, clock, clock::timer},
    settings,
};
use dope_core::{
    client::{Bound, Context, Provider},
    executor::{self, Phase, root},
    topology::lending,
};

use dope_runtime::process::control;

#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct App {
    #[dispatcher(state)]
    pub value: u8,
}

pub struct Rejected<'a, const PARK: bool>(pub &'a Cell<u8>, pub Option<&'a control::Main>);

pub struct Duplicate;

impl executor::Observer<'_> for Duplicate {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<KeyTag<3>>();
}

impl<'d, const PARK: bool> executor::Observer<'d> for Rejected<'_, PARK> {
    type Scope = Infallible;
    const CLAIM: settings::Routes = if PARK {
        settings::Routes::EMPTY
    } else {
        <Duplicate as executor::Observer<'d>>::CLAIM
    };
    const COORDS: usize = schedule::LIMIT + 1;
    const PARK: bool = PARK;

    fn monitor(app: Pin<&Self>) -> Option<&impl executor::Monitor> {
        Some(app.get_ref())
    }
}

impl<const PARK: bool> executor::Monitor for Rejected<'_, PARK> {
    fn record(&self, phase: Phase) {
        let next = match phase {
            Phase::Installed => 1,
            Phase::Parked => unreachable!("park"),
            Phase::Released => return,
            Phase::Stopping => {
                if let Some(main) = self.1 {
                    let done = main.wait_done(Duration::ZERO);
                    assert!(done.is_ok(), "failure precedes cleanup: {done:?}");
                }
                2
            }
            Phase::Finished => 3,
        };
        assert_eq!(self.0.replace(next), next - 1);
    }
}

impl<const PARK: bool> Drop for Rejected<'_, PARK> {
    fn drop(&mut self) {
        assert_eq!(self.0.replace(4), 3);
    }
}

pub struct Client<'app, 'd: 'app> {
    pub lease: Bound<'app, 'd, App>,
    pub value: u8,
}

impl<'d> Provider<'d> for App {
    type Client<'app>
        = Client<'app, 'd>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (provider, scope) = context.into_parts();
        Client {
            lease: scope,
            value: provider.get_ref().value,
        }
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Owner {
    #[pin]
    #[app]
    pub source: App,
}

impl<'d> lending::Root<'d> for Owner {
    type Provider = App;

    fn provider(self: Pin<&Self>) -> Pin<&App> {
        self.project_ref().source
    }
}

pub struct Immediate<'a>(pub usize, pub &'a mut Option<usize>);

pub struct Pending;

pub struct Alarm<'d> {
    pub alarm: timer::Alarm<'d>,
    pub due: Option<clock::Deadline<'d>>,
}

impl<'d> root::Root<'d> for Alarm<'d> {
    type Output = Result<(clock::Deadline<'d>, clock::Moment<'d>), clock::Range>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, wake, _, driver) = context.into_parts();
        let this = root.get_mut();
        let now = driver.driver_ref().clock().now();
        let Some(due) = this.due else {
            let due = match now.try_add(Duration::from_millis(1)) {
                Ok(due) => due,
                Err(error) => return Poll::Ready(Err(error)),
            };
            this.due = Some(due);
            this.alarm.arm(due, wake.into());
            return Poll::Pending;
        };
        this.alarm.poll(now, wake.into()).map(|()| Ok((due, now)))
    }
}

impl<'d> root::Root<'d> for Pending {
    type Output = ();

    fn poll(_: root::Context<'_, 'd, Self>) -> Poll<()> {
        Poll::Pending
    }
}

impl<'d> root::Root<'d> for Immediate<'_> {
    type Output = usize;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (root, _, _, _) = context.into_parts();
        let this = root.get_mut();
        *this.1 = this.1.and_then(|polls| polls.checked_add(1));
        Poll::Ready(this.0)
    }
}
