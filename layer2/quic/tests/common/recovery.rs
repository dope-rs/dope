use dope::core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Reclaimed, Report},
};
use dope::core::{
    Errno,
    driver::{life::Core, route},
    executor::Build,
};
use dope_test::harness::Executor;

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

    pub fn try_run<B: Build>(
        mut self,
        executor: Executor<B>,
        body: impl for<'env, 'd> FnOnce(&mut Core<'env, 'd, B::Shutdown, Self>),
    ) -> Result<Result<(), Error>, String> {
        executor.try_run(&mut self, body)?;
        Ok(self.verify())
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
            _ => Error::Unexpected(event),
        };
        self.state = Err(cause);
    }
}
