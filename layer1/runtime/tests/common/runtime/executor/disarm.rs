use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin::Pin, ptr, time::Duration};

use dope_core::{
    Errno,
    driver::{
        life::{self, finish},
        route::KeyTag,
        schedule, settings,
    },
};
use dope_core::{
    client,
    executor::{
        self, Phase, drive,
        session::{Error, PROPAGATE},
    },
    topology::lending,
};
use o3::alloc;

/// Lifecycle digits: install 1, stop 2, finish 3, drop 4, client drop 5, park 6.
pub struct Observer<'a, const COORDS: usize, const PARK: bool = true> {
    events: &'a Cell<u64>,
    stalled: bool,
    cause: Option<Errno>,
}

impl<'a, const COORDS: usize> Observer<'a, COORDS> {
    pub fn failing(events: &'a Cell<u64>, cause: Errno) -> Self {
        Self {
            events,
            stalled: false,
            cause: Some(cause),
        }
    }
}

impl<'d, const COORDS: usize, const PARK: bool> executor::Observer<'d>
    for Observer<'_, COORDS, PARK>
{
    type Scope = Infallible;
    const COORDS: usize = COORDS;
    const PARK: bool = PARK;
    const CLAIM: settings::Routes = if PARK {
        settings::Routes::EMPTY
    } else {
        settings::Routes::singleton::<KeyTag<0>>()
    };

    fn monitor(app: Pin<&Self>) -> Option<&impl executor::Monitor> {
        Some(app.get_ref())
    }

    fn waiting<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = waits
            && (STOP || !PARK)
            && app.stalled
        {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }

    fn finished(
        app: Pin<&mut Self>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        record(app.events, 3);
        if let Some(cause) = app.cause {
            finish.fail_disarm(cause);
        }
    }
}

impl<const COORDS: usize, const PARK: bool> executor::Monitor for Observer<'_, COORDS, PARK> {
    fn record(&self, phase: Phase) {
        match phase {
            Phase::Installed => record(self.events, 1),
            Phase::Stopping => record(self.events, 2),
            Phase::Parked if self.events.get() & 0xf != 6 => record(self.events, 6),
            _ => {}
        }
    }
}

impl<const COORDS: usize, const PARK: bool> Drop for Observer<'_, COORDS, PARK> {
    fn drop(&mut self) {
        record(self.events, 4);
    }
}

impl<'d> lending::Resume<'d> for Observer<'_, 0> {}

pub struct Client<'app, 'd: 'app, 'a>(client::Bound<'app, 'd, Observer<'a, 0>, &'a Cell<u64>>);

impl<'d, 'a> client::Provider<'d> for Observer<'a, 0> {
    type Client<'app>
        = Client<'app, 'd, 'a>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: client::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (owner, bound) = context.into_parts();
        Client(bound.bind(owner.events))
    }
}

impl Drop for Client<'_, '_, '_> {
    fn drop(&mut self) {
        record(&self.0, 5);
    }
}

#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Child<'state, 'app, 'd: 'app, 'a> {
    #[dispatcher(state)]
    pub client: Pin<&'state Client<'app, 'd, 'a>>,
}

pub struct Restore<'a> {
    pub owner: Observer<'a, 0>,
    pub failure: executor::raw::ParkError,
}

impl<'d, 'a> lending::Root<'d> for Restore<'a> {
    type Provider = Observer<'a, 0>;

    fn provider(self: Pin<&Self>) -> Pin<&Self::Provider> {
        Pin::new(&self.get_ref().owner)
    }
}

impl<'d> executor::raw::Layout<'d> for Restore<'_> {
    type Scope = Infallible;
    type ParkPlan = executor::raw::Flat;
}

// SAFETY: the sole leaf is always the same pinned observer. Both late censuses fail before traversal.
unsafe impl<'d> executor::raw::App<'d> for Restore<'_> {
    type Access = ();
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const PARK: bool = true;

    fn child<'i>(app: Pin<&mut Self>) -> Option<Pin<&mut (impl executor::raw::App<'d> + 'i)>>
    where
        Self: 'i,
    {
        Some(Pin::new(&mut app.get_mut().owner))
    }

    fn census(app: Pin<&Self>, counts: &mut executor::raw::Census) -> Result<(), alloc::Overflow> {
        let events = app.owner.events;
        let prior = events.get();
        record(events, 7);
        if prior == 0x11 {
            return executor::raw::App::census(Pin::new(&app.owner), counts);
        }
        assert_eq!(prior & 0xff, 0x34);
        match app.failure {
            executor::raw::ParkError::Overflow => Err(alloc::Overflow),
            executor::raw::ParkError::Excess(_) => {
                for _ in 0..=schedule::LIMIT {
                    counts.coordinate()?;
                }
                Ok(())
            }
        }
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        assert!(finish.is_forced());
        executor::raw::App::finish(Pin::new(&mut app.get_mut().owner), install, finish);
    }
}

impl<'d> lending::Resume<'d> for Restore<'_> {}

#[derive(Debug)]
struct Output<'a>(&'a Cell<u64>);

impl Drop for Output<'_> {
    fn drop(&mut self) {
        record(self.0, 8);
    }
}

impl<const PARK: bool> Observer<'_, 0, PARK> {
    pub fn timeout(
        session: &mut life::Core<'_, '_, (), impl Report<Event = crate::common::Reported>>,
        cause: Option<Errno>,
    ) {
        let events = Cell::new(0);
        let app = Observer::<0, PARK> {
            events: &events,
            stalled: true,
            cause,
        };
        let clock = session.driver_ref().clock();
        let start = clock.now();
        let result = PROPAGATE.run(session, app, Duration::ZERO, |_| {
            assert!(clock.now() >= start);
            Err::<(), _>(Output(&events))
        });
        assert!(
            matches!(&result, Err(Error::Quiesce {
                output: Err(output),
                drive: drive::Error::QuiescenceTimeout,
                disarm,
            }) if *disarm == cause && ptr::eq(output.0, &events)),
            "{result:?}"
        );
        assert_eq!(events.get(), 0x1234);
        drop(result);
        assert_eq!(events.get(), 0x12348);
    }
}

fn record(events: &Cell<u64>, digit: u64) {
    events.set((events.get() << 4) | digit);
}
