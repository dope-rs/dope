use std::{
    cell::Cell,
    marker::PhantomData,
    mem,
    os::{fd, fd::AsRawFd as _},
    pin::Pin,
    ptr,
};

use dope_sys::{
    engine::{self, Buffer, Rejected, Storage, register, shutdown::Shutdown},
    io::reactor::event,
};
use o3::{
    base::{cell::brand, num::Epoch},
    mem::slot,
};

use crate::{
    Backend, Engine,
    driver::{
        self, Seed, life,
        life::{
            domain::{Closing, Generation, Outcome, Place, Register, Registration},
            epochs::Closed,
            finish::Finish,
            native::{self, host::Host},
        },
        result::{IoOperation, Kernel, Refused},
        retained::flight,
        route,
        route::queues::Pending,
        schedule,
        schedule::{
            clock::{Sample, timer::heap},
            sequence::Owner,
        },
        settings,
        storage::{self, Failure, resident::Arena},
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

fn refuse<Q, C, R>(place: &mut Place<Q>, error: Rejected<Refused, C, R>) -> executor::Error<'_>
where
    Backend: Storage<
            native::Context,
            native::Receive,
            Failure,
            (IoOperation, Kernel),
            Cleanup = C,
            Release = R,
        >,
{
    match error {
        Rejected::Refused(cause) => executor::Error::Refused(cause),
        Rejected::Cleanup(state) => {
            // SAFETY: this exclusive loan initializes only the named recovery arm.
            executor::Error::Cleanup(
                slot::raw::Vacant::new(unsafe { &mut *place.cleanup }).insert(state),
            )
        }
        Rejected::Release(state) => {
            // SAFETY: this exclusive loan initializes only the named release arm.
            executor::Error::Release(
                slot::raw::Vacant::new(unsafe { &mut *place.release }).insert(state),
            )
        }
    }
}

pub(super) fn open<'p, Q>(
    config: &settings::Config,
    seed: impl TryInto<Seed, Error: Into<Kernel>>,
    value: Q,
    interest: impl Registration<Q>,
    place: &'p mut Place<Q>,
) -> Result<Generation<'p, Q>, executor::Error<'p>> {
    let plan = settings::Plan::try_new(config).map_err(Refused::Plan)?;
    let seed = seed
        .try_into()
        .map_err(|error| Refused::kernel(IoOperation::Entropy, error.into()))?;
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
    let resident = Arena::try_new(config.domains().get() as usize).map_err(Refused::from)?;
    let init =
        driver::ReceiveArena::try_allocate(config.receive().count()).map_err(Refused::from)?;
    let schedule = schedule::State::try_new(plan).map_err(Refused::from)?;
    let timer = heap::raw::Store::try_new(config.schedule().timers().count().get())
        .map_err(Refused::from)?;
    // SAFETY: all fallible host allocation precedes native creation.
    // The returned context stays beside its backend until native shutdown.
    let (backend, buffer, receive) =
        match unsafe { <Backend as engine::raw::Create<Host<Backend>, _, _>>::try_new(config) } {
            Ok(parts) => parts,
            Err(error) => return Err(refuse(place, error)),
        };
    let shared = init.initialize(driver::Shared {
        random_seed: seed,
        schedule,
        receive,
        buffer,
        retire: Pending::new(),
        generations: [const { Cell::new(Some(Epoch::INITIAL)) }; route::CAPACITY],
        sequence: Owner::new(),
        timer,
    });
    let fd = interest
        .source(&value)
        .map(|source| (source.fd.as_raw_fd(), source.interest));
    // SAFETY: the exclusive place loan initializes only its ready arm.
    let mut ready = slot::raw::Vacant::new(unsafe { &mut *place.ready }).insert((
        backend,
        (
            (resident, flight::Arena::new()),
            (shared, Source { fd, value }),
        ),
    ));
    let (backend, (_, (_, source))) = ready.get_mut();
    if let Some(source) = source.descriptor() {
        // SAFETY: the owner remains in this place through quiescence. A failed registration
        // drops the backend first, including a registration published before failure.
        unsafe { engine::raw::Register::register(backend, source) }
            .map_err(|cause| Refused::Register(Register::native(cause)))?;
    }
    Ok(Generation(ready))
}

pub(super) fn run<'env, Q, S, I, F, R, E, Report, Reject>(
    domain: Generation<'_, Q>,
    plan: S,
    input: I,
    body: F,
    report: &mut Report,
    rejected: Reject,
) -> Outcome<R, E, Q>
where
    S: storage::Build + 'env,
    Q: 'env,
    I: 'env,
    F: 'env
        + for<'life, 'p, 'd> FnOnce(
            I,
            storage::Loan<'life, 'p, 'd, S>,
            &mut life::Core<'env, 'd, Q, Report>,
        ) -> R,
    Report: event::Report<Event = crate::Reported>,
    Reject: 'env + FnOnce(&Q, S::Error, I, F) -> E,
{
    use dope_sys::memory::Context as _;
    let (mut backend, rest) = domain.0.split();
    let (mut arenas, rest) = rest.split();
    let (mut shared, source) = rest.split();
    let accounts = shared.context().buffer().layout().0.accounts();
    let (resident, flights) = arenas.get_mut();
    let root = life::Root {
        flights,
        resident,
        source: &source,
        report,
        environment: PhantomData::<&'env mut &'env ()>,
    };
    let mut parts = (root, shared.get_mut(), backend.get_mut());
    let (result, Closed { .. }) =
        brand::Identity::scope_pinned(Pin::new(&mut parts), |token, regions, parts| {
            let (root, shared, backend) = parts.get_mut();
            // SAFETY: this generation exclusively owns the inactive mapping and backend.
            let shared = unsafe { shared.enter(accounts) };
            let mut core = root.enter(shared, token, regions, backend);
            core.run_storage(plan, input, body, rejected)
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
    drop(arenas);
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
