use crate::common::{Domains, Routes, routes, runtime};
use dope::core::dope_sys::{
    io::reactor::{
        complete::flags::Flow,
        event::{Reclaimed, Report},
    },
    table::closed::File,
};
use dope::core::driver::life::creation::Cause;
use dope::core::{
    Errno,
    driver::{life::Core, route, settings::Config},
    executor::{self, Build, session::App},
};
use dope::runtime::shutdown;
use dope_test::harness::{Executor, scenario::TIMEOUT};

#[derive(Debug)]
pub struct Teardown<const N: usize> {
    state: Result<([(route::Route, bool); N], bool), Error>,
}

#[derive(Debug)]
pub enum Error {
    Unexpected(crate::common::Reported),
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

    pub(crate) fn try_drive<R>(
        self,
        config: Config,
        body: impl for<'env, 'd> FnOnce(
            &mut Core<'env, 'd, shutdown::Source, Self>,
            shutdown::Trigger,
            &'d mut [Domains; N],
            Routes<'d>,
        ) -> R,
    ) -> Result<R, runtime::Error>
    where
        [Domains; N]: Default,
    {
        let (source, stop) = shutdown::Pair::new()
            .map_err(runtime::Error::Shutdown)?
            .split();
        self.try_run(Executor(source, config), |core, domains, seeds| {
            body(core, stop, domains, seeds)
        })?
        .map_err(runtime::Error::Retire)
    }

    pub(crate) fn try_finish<'d, D: executor::raw::App<'d>>(
        app: &mut App<'_, '_, 'd, D, Self, shutdown::Source>,
        stop: shutdown::Trigger,
    ) -> Result<(), runtime::Error> {
        stop.fire().map_err(runtime::Error::Signal)?;
        app.run(TIMEOUT).map(drop).map_err(runtime::Error::Drive)
    }

    pub fn try_run<'env, B: Build, R>(
        mut self,
        Executor(source, config): Executor<B>,
        body: impl 'env
        + for<'d> FnOnce(
            &mut Core<'env, 'd, B::Shutdown, Self>,
            &'d mut [Domains; N],
            Routes<'d>,
        ) -> R,
    ) -> Result<Result<R, Error>, runtime::Error>
    where
        B::Shutdown: 'env,
        [Domains; N]: Default,
    {
        let mut place = Default::default();
        let output = source
            .try_build(config, &mut place)
            .map_err(|error| runtime::Error::from(Cause::Create(error.kind())))?
            .run(
                (),
                body,
                |body, _, core, domains, seed| body(core, domains, routes(seed)),
                &mut self,
            )
            .map_err(|error| runtime::Error::from(Cause::Domain(error.cause())))?;
        Ok(self.verify().map(|()| output))
    }

    pub fn verify(self) -> Result<(), Error> {
        let (routes, _) = self.state?;
        if let Some((route, _)) = routes.into_iter().find(|(_, seen)| !*seen) {
            return Err(Error::Missing(route));
        }
        Ok(())
    }
}

impl<const N: usize> Report for Teardown<N> {
    type Event = crate::common::Reported;

    fn report(&mut self, event: crate::common::Reported) {
        let Ok((routes, shutdown)) = &mut self.state else {
            return;
        };
        let cause = match &event {
            Reclaimed::RecvRoute {
                target,
                result,
                flow,
            } if result.is_ok() || matches!((result, flow), (Err(Errno::CANCELED), Flow::Last)) => {
                match routes
                    .iter_mut()
                    .find(|(route, _)| *route == target.route())
                {
                    Some((_, seen)) if !*seen => {
                        *seen = *flow == Flow::Last;
                        return;
                    }
                    Some((route, _)) => Error::Duplicate(*route),
                    None => Error::Unexpected(event),
                }
            }
            Reclaimed::Shutdown if !*shutdown => {
                *shutdown = true;
                return;
            }
            Reclaimed::Shutdown => Error::DuplicateShutdown,
            Reclaimed::Close {
                file: File::Closed(Ok(())),
                reactor: Ok(()),
                ..
            } => return,
            _ => Error::Unexpected(event),
        };
        self.state = Err(cause);
    }
}
