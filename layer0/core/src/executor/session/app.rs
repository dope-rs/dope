use std::{ops, time};

use o3::base::time::Positive;

use crate::executor::{
    self, drain,
    drive::{self, clock},
    root, session,
};

/// Live application view scoped to one installed session.
#[repr(transparent)]
pub struct App<'app, 'life: 'app, 'd: 'life, D: executor::raw::Layout<'d>, Report, Q = ()> {
    pub(crate) access: session::access::Access<'app, 'life, 'd, D, Report, Q>,
}

impl<'app, 'life: 'app, 'd: 'life, D, Q, Report: crate::io::Report>
    App<'app, 'life, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub fn drive<R>(&mut self, root: R) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        self.access.reborrow().drive(clock::wall(), root)
    }

    pub fn run(self) -> Result<executor::Requested<Q>, drive::Error> {
        self.access.run()?;
        Ok(executor::Requested::new())
    }

    /// Returns a completed root or the shutdown request after dropping the pending root.
    /// A root completed in the shutdown turn keeps its output.
    pub fn drive_until<R>(
        self,
        root: R,
    ) -> Result<ops::ControlFlow<R::Output, executor::Requested<Q>>, drive::Error>
    where
        R: root::Root<'d>,
    {
        Ok(self
            .access
            .drive_until(root)?
            .map_continue(|()| executor::Requested::new()))
    }

    /// Drives one root with a wall-clock deadline, checked between executor turns.
    /// Each root poll must return to the executor for the deadline to be observed.
    pub fn drive_for<R>(
        &mut self,
        timeout: time::Duration,
        root: R,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let source = clock::Bound::until(clock::wall(), timeout)?;
        self.access.reborrow().drive(source, root)
    }

    /// Serves until shutdown or the wall-clock deadline, checked between turns.
    /// Each application transition must return to the executor.
    pub fn run_for(self, timeout: time::Duration) -> Result<executor::Requested<Q>, drive::Error> {
        self.access.run_for(timeout)?;
        Ok(executor::Requested::new())
    }

    pub fn run_drain(self, timeout: Positive) -> Result<drain::Report<Q>, drive::Error>
    where
        D: executor::raw::Drain<'d>,
    {
        let outcome = self.access.run_drain(timeout)?;
        Ok(drain::Report::new(executor::Requested::new(), outcome))
    }

    /// Returns a completed root, or drains after shutdown once the pending root is dropped.
    /// A root completed in the shutdown turn keeps its output; the drain timeout starts at shutdown.
    pub fn drive_drain<R>(
        self,
        timeout: Positive,
        root: R,
    ) -> Result<ops::ControlFlow<R::Output, drain::Report<Q>>, drive::Error>
    where
        D: executor::raw::Drain<'d>,
        R: root::Root<'d>,
    {
        Ok(self
            .access
            .drive_drain(timeout, root)?
            .map_continue(|outcome| drain::Report::new(executor::Requested::new(), outcome)))
    }
}

impl<'app, 'life: 'app, 'd: 'life, D, Q, Report: crate::io::Report> ops::Deref
    for App<'app, 'life, 'd, D, Report, Q>
where
    D: executor::raw::Layout<'d>,
{
    type Target = session::access::Access<'app, 'life, 'd, D, Report, Q>;

    fn deref(&self) -> &Self::Target {
        &self.access
    }
}

impl<'d, D: executor::raw::Layout<'d>, Q, Report: crate::io::Report> ops::DerefMut
    for App<'_, '_, 'd, D, Report, Q>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.access
    }
}
