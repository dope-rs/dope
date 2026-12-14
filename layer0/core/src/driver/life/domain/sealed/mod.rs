use dope_sys::{engine::register, io::reactor::event, memory::Context as _};
use o3::{
    base::cell::region,
    buffer::storage::provided::{self, Arenas as _},
    depot::heap::leased,
};

use crate::{
    driver::{
        self, Seed, life,
        life::{
            Closed,
            domain::{Access, Closing, Generation, Outcome, Place},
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
    let (pair, receive, ready) = host::try_new(&plan, &mut place.0, Access(()))?;
    let state = driver::Shared {
        random_seed: seed,
        schedule,
        receive,
        sequence: Owner::new(),
    };
    let active = pair.install(init, state, timer);
    let (value, plan) = source;
    let mut ready = ready.insert((active, (flight::Arena::new(), register::Owner::new(value))));
    let (pair, (_, source)) = ready.get_mut();
    if let Some(source) = plan.bind(source) {
        host::register(pair.parts_mut(Access(())).0, Registered(source))
            .map_err(Refused::Register)?;
    }
    Ok(Generation(ready))
}

pub(super) fn run<'env, Q, A, F, R, Report, D, E>(
    mut domain: Generation<'_, Q>,
    arenas: &mut A,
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
    let (pair, (flights, source)) = domain.0.get_mut();
    let (backend, shared) = pair.parts_mut(Access(()));
    let accounts = shared.context().state().0.layout().accounts();
    let mut batch = ((shared, accounts), arenas);
    let mut state = (backend, flights, source, report, &mut domains);
    let (result, ended) = batch.scope(
        &mut state,
        |seed, provided::Roots((shared, roots)), fields| {
            let (backend, flights, source, report, domains) = fields;
            let (core, leaf) =
                life::Core::enter(backend, flights, shared, source, &mut **report, seed);
            body(provided::Roots(roots), core, domains, leaf)
        },
    );
    let (pair, rest) = domain.0.split();
    let (flights, source) = rest.split();
    let (backend, shared) = pair.into_inner().release(ended);
    let retired = backend.retired;
    let closed = backend.try_stop(shared.into_pool());
    drop(flights);
    drop(domains);
    Closing::finish(result, source.into_inner().into_inner(), closed, retired)
}
