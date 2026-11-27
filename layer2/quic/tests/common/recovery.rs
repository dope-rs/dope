use dope::{
    core::executor::{self, Build, Op, Startup},
    core::{
        Errno,
        driver::{
            life::{creation::Attempt, domain},
            route, settings, storage,
        },
        io::Reclaimed,
    },
    runtime::shutdown,
};

pub fn executor<B: Build>(source: B, config: settings::Config) -> domain::Generation<B::Shutdown> {
    let mut attempt = Attempt::new();
    let admitted = source.try_build(&mut attempt, config);
    match admitted {
        Ok(generation) => Ok(generation),
        Err(ref error) => Err(error.kind()),
    }
    .expect("driver admission")
}

pub fn run<
    S: storage::Direct,
    O: Op<S, shutdown::Source, Teardown<N>>,
    const N: usize,
>(
    generation: domain::Generation<shutdown::Source>,
    storage: S,
    routes: [route::Id; N],
    operation: O,
) -> (O::Output, Result<(), Error>) {
    let mut teardown = Teardown::new(routes);
    let mut native = domain::Teardown::default();
    let retired = executor::enter(generation, &mut native, storage, operation, &mut teardown);
    let output = match retired {
        Ok(output) => Ok(output),
        Err(ref error) => Err(error.cause()),
    }
    .expect("driver retirement");
    (output, teardown.verify())
}

pub fn scoped<
    A: o3::buffer::raw::Arenas,
    Q: Startup,
    O: Op<storage::Scope<A>, Q, dope_test::reclaim::Events, Output = ()>,
>(
    generation: domain::Generation<Q>,
    arenas: A,
    operation: O,
) -> Vec<Reclaimed> {
    let mut reports = dope_test::reclaim::Events::default();
    let mut native = domain::Teardown::default();
    let retired = executor::scope(
        generation,
        &mut native,
        storage::Scope::new(arenas),
        operation,
        &mut reports,
    );
    retired.as_ref().map_err(|error| error.cause()).expect("driver retirement");
    reports.0
}

#[derive(Debug)]
pub struct Teardown<const N: usize> {
    state: Result<([(route::Route, bool); N], bool), Error>,
}

#[derive(Debug)]
pub enum Error {
    Unexpected(Reclaimed),
    Duplicate(route::Route),
    DuplicateShutdown,
    Missing(route::Route),
}

impl<const N: usize> Teardown<N> {
    pub fn new(expected: [route::Id; N]) -> Self {
        Self {
            state: Ok((expected.map(|id| (id.into(), false)), false)),
        }
    }

    pub fn verify(self) -> Result<(), Error> {
        let (routes, _) = self.state?;
        if let Some((route, _)) = routes.into_iter().find(|(_, seen)| !*seen) {
            return Err(Error::Missing(route));
        }
        Ok(())
    }
}

impl<const N: usize> dope::core::io::Report for Teardown<N> {
    fn report(&mut self, event: Reclaimed) {
        use dope::core::io::event::batch::Flow;
        let Ok((routes, shutdown)) = &mut self.state else {
            return;
        };
        let cause = match &event {
            Reclaimed::RecvRoute {
                target,
                result: Err(Errno::CANCELED),
                flow: Flow::Last,
            } => match routes
                .iter_mut()
                .find(|(route, _)| *route == target.route())
            {
                Some((_, seen)) if !*seen => {
                    *seen = true;
                    return;
                }
                Some((route, _)) => Error::Duplicate(*route),
                None => Error::Unexpected(event),
            },
            Reclaimed::Shutdown if !*shutdown => {
                *shutdown = true;
                return;
            }
            Reclaimed::Shutdown => Error::DuplicateShutdown,
            _ => Error::Unexpected(event),
        };
        self.state = Err(cause);
    }
}
