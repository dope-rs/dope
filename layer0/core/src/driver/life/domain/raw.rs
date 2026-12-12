use std::{
    marker::PhantomData,
    mem,
    os::{fd, fd::AsRawFd as _},
    pin::Pin,
    ptr,
};

use dope_sys::{
    engine::{self, Buffer, Rejected, register, shutdown::Shutdown},
    io::reactor::event,
};
use o3::{
    base::cell::{brand, region},
    mem::slot,
};

use crate::{
    Backend, Engine,
    driver::{
        self, Seed, life,
        life::{
            domain::{Closing, Generation, Outcome, Place, Registration},
            epochs::Closed,
            finish::Finish,
            native::host::Host,
        },
        result::Refused,
        retained::flight,
        schedule,
        schedule::{
            clock::{Sample, timer::heap},
            sequence::Owner,
        },
        settings,
        storage,
    },
    executor::{self, session},
    topology::lending,
};

pub(in crate::driver::life) struct Source<Q: ?Sized> {
    fd: Option<(fd::RawFd, register::Interest)>,
    value: Q,
}

impl<Q: ?Sized> Source<Q> {
    pub(in crate::driver::life) fn owner(&self) -> &Q {
        &self.value
    }

    pub(in crate::driver::life) fn descriptor(&self) -> Option<register::Source<'_>> {
        self.fd.map(|(fd, interest)| register::Source {
            // SAFETY: value owns this descriptor through backend shutdown. The borrow
            // cannot outlive the source that admitted it.
            fd: unsafe { fd::BorrowedFd::borrow_raw(fd) },
            interest,
        })
    }
}

pub(super) fn open<'p, Q>(
    config: &settings::Config,
    seed: impl TryInto<Seed, Error: Into<crate::Errno>>,
    value: Q,
    interest: impl Registration<Q>,
    place: &'p mut Place<Q>,
) -> Result<Generation<'p, Q>, executor::Error<'p>> {
    let plan = settings::Plan::try_new(config).map_err(Refused::Plan)?;
    let seed = seed
        .try_into()
        .map_err(|error| Refused::Entropy(error.into()))?;
    build(plan, seed, value, interest, place)
}

fn build<'p, Q>(
    plan: settings::Plan<'_>,
    seed: Seed,
    value: Q,
    interest: impl Registration<Q>,
    place: &'p mut Place<Q>,
) -> Result<Generation<'p, Q>, executor::Error<'p>> {
    let config = plan.config();
    let init =
        driver::ReceiveArena::try_allocate(config.receive().count()).map_err(Refused::from)?;
    let schedule = schedule::State::try_new(plan).map_err(Refused::from)?;
    let timer = heap::raw::Store::try_new(config.schedule().timers().count().get())
        .map_err(Refused::from)?;
    let place = ptr::from_mut(place);
    // SAFETY: recovery is uninitialized backing under the sole place loan.
    let recovery = unsafe { &mut *(*place).recovery };
    // SAFETY: all fallible host allocation precedes native creation. Success has no
    // recovery loan and the context stays beside its backend until native shutdown.
    let (backend, buffer, receive) = match unsafe {
        <Backend as engine::raw::Create<Host, _, Refused>>::try_new(&plan, recovery)
    } {
        Ok(parts) => parts,
        Err(Rejected::Refused(cause)) => return Err(cause.into()),
        Err(Rejected::Cleanup(state)) => return Err(executor::Error::Cleanup(state)),
        Err(Rejected::Release(state)) => return Err(executor::Error::Release(state)),
    };
    let shared = init.initialize(driver::Shared {
        random_seed: seed,
        schedule,
        receive,
        buffer,
        sequence: Owner::new(),
        timer,
    });
    let fd = interest
        .source(&value)
        .map(|source| (source.fd.as_raw_fd(), source.interest));
    // SAFETY: successful creation ended the recovery loan before taking the ready arm.
    let mut ready = unsafe { slot::raw::Adopt::vacant((&raw mut (*place).ready).cast()) }.insert((
        backend,
        (flight::Arena::new(), (shared, Source { fd, value })),
    ));
    let (backend, (_, (_, source))) = ready.get_mut();
    if let Some(source) = source.descriptor() {
        // SAFETY: the owner remains in this place through quiescence. A failed registration
        // drops the backend first, including a registration published before failure.
        unsafe { engine::raw::Register::register(backend, source) }.map_err(Refused::Register)?;
    }
    Ok(Generation(ready))
}

pub(super) fn run<'env, Q, A, F, R, E, Report, D>(
    domain: Generation<'_, Q>,
    external: &mut A,
    report: &mut Report,
    body: F,
) -> Outcome<R, E, Q>
where
    A: storage::raw::Arenas + 'env,
    Q: 'env,
    D: Default + 'env,
    F: for<'d> FnOnce(
        storage::Roots<'d, A>,
        life::Core<'env, 'd, Q, Report>,
        &'d mut D,
        region::Seed<'d, ((), ())>,
    ) -> (Result<R, E>, Closed),
    Report: event::Report<Event = crate::Reported>,
{
    use dope_sys::memory::Context as _;
    let (mut backend, rest) = domain.0.split();
    let (mut flights, rest) = rest.split();
    let (mut shared, source) = rest.split();
    let accounts = shared.context().buffer().layout().0.accounts();
    let mut domains = D::default();
    let root = life::Root {
        flights: flights.get_mut(),
        source: &source,
        report,
        environment: PhantomData::<&'env mut &'env ()>,
    };
    let mut parts = (
        root,
        shared.get_mut(),
        backend.get_mut(),
        external,
        &mut domains,
    );
    let (result, Closed { .. }) = region::Seed::scope(&mut parts, |seed, parts| {
        let (trunk, leaf) = seed.split();
        let (token, regions) = brand::Identity::claim(trunk);
        let (root, shared, backend, external, domains) = parts;
        // SAFETY: this generation exclusively owns the inactive mapping and backend.
        let shared = unsafe { shared.enter(accounts) };
        // SAFETY: the private body retires this core and returns its native
        // retirement proof. No generation loan can escape in its result.
        let (roots, terminal) = unsafe { external.enter() };
        let core = root.enter(shared, token, regions, backend);
        let (result, closed) = body(storage::Roots(roots), core, &mut **domains, leaf);
        terminal.for_each(drop);
        (result, closed)
    });
    // SAFETY: retirement returned Closed from this generation, and its last loan
    // ended with the branded scope. The arena and its paying budgets are still live.
    unsafe { shared.get_mut().refund_ended() };
    const { assert!(!mem::needs_drop::<<Engine as Buffer>::Context>()) };
    // SAFETY: native retirement ended every loan from this consumed arena.
    // Its concrete buffer has no destructor, and Shared's other fields
    // neither access it nor issue native work. No projection survives
    // the arena's destruction; only this owner reaches native shutdown.
    let buffer = unsafe { ptr::read(shared.context().buffer()) };
    drop(shared);
    let closed = backend.into_inner().try_shutdown(buffer);
    drop(flights);
    drop(domains);
    Closing::finish(result, source.into_inner().value, closed)
}

/// # Safety
/// Resume only the exact stopped head and plan returned by child native finish.
/// Transfer final destruction of that head; its enclosing owner must not drop it again.
pub(crate) unsafe fn resume<'app, 'env: 'd, 'd, Q, Report, D, S>(
    core: &'app mut life::Core<'env, 'd, Q, Report>,
    backing: Pin<&'app executor::raw::Backing<'d, D, S>>,
) -> session::App<'app, 'env, 'd, D, Report, Q, S>
where
    'd: 'app,
    Report: event::Report<Event = crate::Reported>,
    D: executor::raw::App<'d>,
    S: lending::raw::Project<App = D>,
{
    let stored = backing.pin();
    // SAFETY: child native finish ended the loans of this exact stopped parent.
    unsafe {
        D::released(lending::raw::Project::exclusive(
            core.token.pin_mut(stored).project().app,
        ))
    };
    let install = life::Install::new(backing, core.driver_ref());
    session::App {
        core,
        stored,
        install,
    }
}

pub(crate) fn shutdown<'app, 'env: 'd, 'd, D, Report: event::Report<Event = crate::Reported>, Q>(
    app: &mut session::App<'app, 'env, 'd, D, Report, Q>,
    start: Sample,
) where
    'd: 'app,
    D: executor::raw::App<'d>,
{
    let (token, driver, schedule) = app.core.split();
    let turn = schedule.begin_at(start);
    let mut owner = lending::raw::Project::exclusive(token.pin_mut(app.stored).project().app);
    // SAFETY: the generative client body ended before shutdown of its owner.
    unsafe { D::released(owner.as_mut()) };
    D::shutdown(owner, turn.turn(), driver);
}

pub(crate) fn finish<'app, 'env: 'd, 'd, H, T, C: Copy>(
    app: session::App<
        'app,
        'env,
        'd,
        H::Joined<T>,
        impl event::Report<Event = crate::Reported>,
        impl Sized,
        impl lending::raw::Project<App = H::Joined<T>>,
    >,
    forced: bool,
    source: C,
) -> (H::Retired, H::Time<C>, Option<dope_sys::Errno>)
where
    'd: 'app,
    H: lending::raw::Head<'d>,
    T: executor::raw::App<'d>,
{
    let session::App {
        core,
        stored,
        install,
    } = app;
    core.pending = None;
    let result = {
        let mut finish = Finish::new(&mut core.lifecycle, forced);
        let mut stored = core.token.pin_mut(stored).project();
        // SAFETY: the sole stopped App consumed its root and Install after native suspension.
        let (head, source) = unsafe {
            H::retire::<T, C>(
                lending::raw::Project::exclusive(stored.app.as_mut()),
                install,
                &mut finish,
                stored.park,
                source,
            )
        };
        // SAFETY: final traversal ended every loan into this exact backing.
        unsafe { lending::raw::Project::release(stored.app) };
        (head, source, finish.disarm_error())
    };
    core.lifecycle.finish::<false, true>();
    result
}
