use dope_sys::{engine::register, io::reactor::event, memory::Context as _, thread};
use o3::{
    base::{Either, cell::region},
    buffer::storage::provided,
    depot::heap::leased,
    mem::slot,
};

use crate::{
    Engine, Permits, Pool,
    driver::{
        self, Seed, life,
        life::{
            domain::{Closing, Generation, Outcome, Parts, Place},
            epochs::Closed,
        },
        result::Refused,
        retained::flight,
        schedule::{self, sequence::Owner},
        settings,
    },
    executor,
    ring::sealed::host,
};

pub(crate) mod retire;
mod sources;
use sources::Registration;

pub(crate) struct Opened<'p, Q>(Engine, Pool, Permits, slot::Vacant<'p, Q>);

impl<'p, Q> Opened<'p, Q> {
    pub(crate) fn new(
        engine: Engine,
        pool: Pool,
        receive: Permits,
        ready: slot::Vacant<'p, Q>,
    ) -> Self {
        Self(engine, pool, receive, ready)
    }
}

pub(crate) struct Registered<'a>(register::Source<'a>);

impl<'a> Registered<'a> {
    pub(crate) fn into_source(self) -> register::Source<'a> {
        self.0
    }
}

pub(super) fn open<'p, Q>(
    config: &settings::Config,
    seed: impl TryInto<Seed, Error: Into<crate::Errno>>,
    source: (Q, impl Registration<Q>),
    place: &'p mut Place<Q>,
) -> Result<Generation<'p, Q>, executor::Error<'p>> {
    let plan = settings::Plan::try_new(config).map_err(Refused::Plan)?;
    let seed = seed
        .try_into()
        .map_err(|error| Refused::Entropy(error.into()))?;
    build(plan, seed, source, place)
}

fn build<'p, Q>(
    plan: settings::Plan<'_>,
    seed: Seed,
    source: (Q, impl Registration<Q>),
    place: &'p mut Place<Q>,
) -> Result<Generation<'p, Q>, executor::Error<'p>> {
    let config = plan.config();
    let init =
        driver::ReceiveArena::try_allocate(config.receive().count()).map_err(Refused::from)?;
    let schedule = schedule::State::try_new(plan, crate::Backend).map_err(Refused::from)?;
    let timer = leased::Storage::try_new(config.schedule().timers().count().get())
        .map_err(Refused::from)?;
    let Opened(backend, buffer, receive, ready) = host::try_new(&plan, &mut place.0)?;
    let state = driver::Shared {
        random_seed: seed,
        schedule,
        receive,
        sequence: Owner::new(),
    };
    let shared = init.initialize(driver::Context::new((buffer, state), timer));
    let (value, plan) = source;
    let mut ready = ready.insert((
        backend,
        (flight::Arena::new(), (shared, register::Owner::new(value))),
    ));
    let (backend, (_, (_, source))) = ready.get_mut();
    if let Some(source) = plan.bind(source) {
        host::register(backend, Registered(source)).map_err(Refused::Register)?;
    }
    Ok(Generation(ready))
}

pub(super) fn activate<Q>(parts: &mut Parts<Q>) -> life::Root<'_, Q> {
    let (backend, (flights, (shared, source))) = parts;
    let accounts = shared.context().state().0.layout().accounts();
    // SAFETY: this generation exclusively owns the inactive mapping and backend.
    let shared = unsafe { shared.enter(accounts) };
    life::Root {
        backend,
        flights,
        shared,
        source,
    }
}

pub(super) fn run<'env, Q, A, F, R, E, Report, D>(
    mut domain: Generation<'_, Q>,
    external: &mut A,
    report: &mut Report,
    body: F,
) -> Outcome<R, E, Q>
where
    A: provided::Arenas + 'env,
    Q: 'env,
    D: Default + 'env,
    F: for<'d> FnOnce(
        provided::Roots<'d, A>,
        life::Core<'env, 'd, Q, Report>,
        &'d mut D,
        region::Seed<'d, ((), ())>,
    ) -> (Result<R, E>, Closed),
    Report: event::Report<Event = crate::Reported>,
{
    let mut domains = D::default();
    let mut state = (domain.0.get_mut(), report, &mut domains);
    let (result, ended) = external.scope(&mut state, |seed, roots, fields| {
        let (parts, report, domains) = fields;
        let (core, leaf) = activate(parts).enter(&mut **report, seed);
        body(roots, core, domains, leaf)
    });
    let (backend, flights, shared, source) = Retired::split(domain.0, Either::Left(ended));
    let buffer = shared.into_pool();
    let closed = Engine::try_stop(backend, buffer);
    drop(flights);
    drop(domains);
    Closing::finish(result, source.into_inner().into_inner(), closed)
}

pub(crate) struct Retired<'p>(slot::Occupied<'p, driver::ReceiveArena>);

impl<'p> Retired<'p> {
    pub(super) fn split<Q>(
        parts: slot::Occupied<'p, Parts<Q>>,
        _: Either<Closed, &thread::raw::Ended>,
    ) -> (
        slot::Occupied<'p, Engine>,
        slot::Occupied<'p, flight::Arena>,
        Self,
        slot::Occupied<'p, register::Owner<Q>>,
    ) {
        let (backend, rest) = parts.split();
        let (flights, rest) = rest.split();
        let (shared, source) = rest.split();
        (backend, flights, Self(shared), source)
    }

    pub(crate) fn into_pool(mut self) -> crate::Pool {
        unsafe { self.0.get_mut().refund_ended() };
        self.0.into_inner().into_pool()
    }
}
