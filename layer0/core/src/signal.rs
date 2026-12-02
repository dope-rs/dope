use std::{
    cell::Cell,
    convert::Infallible,
    ops::{self, ControlFlow},
    os::fd,
    task::Poll,
};

use crate::{
    dope_sys::thread::signal::Signal as _,
    driver::{
        life::{creation, domain},
        schedule::ready::wake::{self, store::Slot},
        settings,
    },
    executor::{
        self, create,
        drive::{self, clock},
        root, session,
    },
    platform::signal,
};

pub type Error = <signal::Source<'static> as crate::dope_sys::thread::signal::Signal>::Error;

/// Owns the process signal across executor generations.
pub struct Signal<'process> {
    source: signal::Source<'process>,
    result: Cell<Option<Result<(), Error>>>,
}

impl<'process> Signal<'process> {
    pub const fn new(source: signal::Source<'process>) -> Self {
        Self {
            source,
            result: Cell::new(None),
        }
    }

    pub fn result(&self) -> Option<Result<(), Error>> {
        self.result.get()
    }
}

impl fd::AsFd for Signal<'_> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.source.as_fd()
    }
}

impl executor::Startup for &mut Signal<'_> {
    type Error = Infallible;

    fn observed(&self, _request: executor::Requested<Self>) -> ControlFlow<()> {
        if self.result.get().is_none() {
            self.result.set(Some(self.source.wait()));
        }
        ControlFlow::Break(())
    }
}

impl<Q: executor::Startup> executor::Startup<Q> for (&Q, &Slot<'_>) {
    type Error = Q::Error;
    const INTEREST: crate::dope_sys::engine::register::Interest = Q::INTEREST;

    fn installed(&self) -> Result<(), Self::Error> {
        self.0.installed()
    }

    fn observed(&self, request: executor::Requested<Q>) -> ControlFlow<()> {
        let _ = self.0.observed(request);
        self.1.wake_once();
        ControlFlow::Continue(())
    }

    fn failed(&self) {
        self.0.failed();
    }
}

impl<'source, 'process> executor::Build for &'source mut Signal<'process> {
    type Shutdown = Self;

    fn try_build(
        self,
        config: settings::Config,
    ) -> Result<domain::Generation<Self>, create::Error> {
        domain::Generation::new(creation::try_driver(config)?)
            .poll(self, <Self as executor::Startup>::INTEREST)
            .map_err(create::Error::from)
    }
}

/// One reborrowable waiter inside its live application.
pub struct Wait<'signal, 'd> {
    result: &'signal Cell<Option<Result<(), Error>>>,
    wake: &'signal Slot<'d>,
}

impl<'d> Wait<'_, 'd> {
    pub fn poll(&mut self, wake: wake::Waker<'d>) -> Poll<Result<(), Error>> {
        match self.result.get() {
            Some(result) => Poll::Ready(result),
            None => {
                self.wake.set(wake);
                Poll::Pending
            }
        }
    }
}

/// Keeps the root alive to perform its own shutdown cleanup.
pub struct App<'signal, 'app, 'env: 'd, 'd: 'app, D: executor::raw::Layout<'d>, Report, Q> {
    app: &'signal mut session::App<'app, 'env, 'd, D, Report, Q>,
    wake: &'signal Slot<'d>,
}

impl<'app, 'env: 'd, 'd: 'app, 'source, 'process, D, Report: crate::io::Report>
    session::App<'app, 'env, 'd, D, Report, &'source mut Signal<'process>>
where
    D: executor::raw::App<'d>,
{
    pub fn with_signal<R>(
        &mut self,
        run: impl for<'signal> FnOnce(
            App<'signal, 'app, 'env, 'd, D, Report, &'source mut Signal<'process>>,
            Wait<'signal, 'd>,
        ) -> R,
    ) -> R {
        let wake = Slot::empty();
        let source = self.core.source;
        let result = &source.result;
        run(
            App {
                app: self,
                wake: &wake,
            },
            Wait {
                result,
                wake: &wake,
            },
        )
    }
}

impl<'app, 'env: 'd, 'd: 'app, D, Report: crate::io::Report, Q>
    App<'_, 'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub fn drive<R>(&mut self, root: R) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
    {
        let source = self.app.core.source;
        self.app
            .drive_with(clock::wall(), root, &(source, self.wake))
    }
}

impl<'app, 'env: 'd, 'd: 'app, D: executor::raw::Layout<'d>, Report, Q> ops::Deref
    for App<'_, 'app, 'env, 'd, D, Report, Q>
{
    type Target = session::App<'app, 'env, 'd, D, Report, Q>;

    fn deref(&self) -> &Self::Target {
        self.app
    }
}

impl<'d, D: executor::raw::Layout<'d>, Report, Q> ops::DerefMut
    for App<'_, '_, '_, 'd, D, Report, Q>
{
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.app
    }
}
