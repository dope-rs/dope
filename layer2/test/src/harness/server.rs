use std::{convert, net, time};

use dope_core::{
    io::{socket, socket::Listener},
    platform::thread,
};
use dope_runtime::process::{self, control};

use crate::harness::scenario::run;

const STARTUP_TIMEOUT: time::Duration = time::Duration::from_secs(2);
const E2E_DEADLINE: time::Duration = time::Duration::from_secs(30);

#[derive(Debug)]
pub enum Error {
    Bind(socket::BindError),
    InvalidTimeouts {
        startup: time::Duration,
        deadline: time::Duration,
    },
}

pub struct Pair {
    listener: Listener,
    startup: time::Duration,
    deadline: time::Duration,
}

impl Pair {
    pub fn bind() -> Result<Self, Error> {
        Self::listen(net::SocketAddr::from(([127, 0, 0, 1], 0)))
    }

    pub fn listen(bind: net::SocketAddr) -> Result<Self, Error> {
        Ok(Self {
            listener: Listener::bind(bind).map_err(Error::Bind)?,
            startup: STARTUP_TIMEOUT,
            deadline: E2E_DEADLINE,
        })
    }

    pub fn timeouts(
        mut self,
        startup: time::Duration,
        deadline: time::Duration,
    ) -> Result<Self, Error> {
        if startup.is_zero() || deadline <= startup {
            return Err(Error::InvalidTimeouts { startup, deadline });
        }
        self.startup = startup;
        self.deadline = deadline;
        Ok(self)
    }

    pub fn addr(&self) -> net::SocketAddr {
        self.listener.local_addr()
    }

    pub fn run<S, C, R, E>(self, server: S, client: C) -> Result<R, run::Error<E>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>, Listener) -> Result<(), E> + Send,
        C: FnOnce(net::SocketAddr) -> R,
        E: Send,
    {
        let Self {
            listener,
            startup,
            deadline,
        } = self;
        let bind = listener.local_addr();
        Self::execute(
            bind,
            startup,
            deadline,
            move |source| server(source, listener),
            client,
        )
    }

    /// Consumes the exact server outcome in its owning thread's final assertion.
    pub fn check<S, C, F, R, E>(
        self,
        server: S,
        client: C,
        check: F,
    ) -> Result<R, run::Error<convert::Infallible>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>, Listener) -> Result<(), E> + Send,
        C: FnOnce(net::SocketAddr) -> R,
        F: FnOnce(Result<(), E>) + Send,
    {
        self.run(
            move |source, listener| {
                check(server(source, listener));
                Ok(())
            },
            client,
        )
    }

    /// Checks a server outcome without passing the reserved listener to it.
    pub fn verify<S, C, F, R, T, E>(
        self,
        server: S,
        client: C,
        check: F,
    ) -> Result<R, run::Error<convert::Infallible>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>) -> Result<T, E> + Send,
        C: FnOnce(net::SocketAddr) -> R,
        F: FnOnce(Result<T, E>) + Send,
    {
        self.run_unbound(
            move |source| {
                check(server(source));
                Ok(())
            },
            client,
        )
    }

    pub fn run_unbound<S, C, R, E>(self, server: S, client: C) -> Result<R, run::Error<E>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>) -> Result<(), E> + Send,
        C: FnOnce(net::SocketAddr) -> R,
        E: Send,
    {
        let (bind, startup, deadline) = {
            let Self {
                listener,
                startup,
                deadline,
            } = self;
            (listener.local_addr(), startup, deadline)
        };
        Self::execute(bind, startup, deadline, server, client)
    }

    fn execute<S, C, R, E>(
        bind: net::SocketAddr,
        startup: time::Duration,
        deadline: time::Duration,
        server: S,
        client: C,
    ) -> Result<R, run::Error<E>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>) -> Result<(), E> + Send,
        C: FnOnce(net::SocketAddr) -> R,
        E: Send,
    {
        use crate::harness::scenario::process::Deadline;

        Deadline::with(deadline, |_| {
            let (main, worker) = control::Main::try_pair().map_err(run::Error::ShutdownCreate)?;
            let ((outcome, stopped), served) = thread::Join::scope(
                move || worker.run(server),
                process::STACK,
                |join| {
                    let result = (move || main.run(startup, || client(bind)))();
                    (result, join.finish())
                },
            )
            .map_err(run::Error::Start)?;
            let outcome = outcome.map_err(run::Error::Readiness)?;
            match served {
                control::Outcome::Done(()) => {}
                control::Outcome::Failed { output, report } => {
                    return Err(run::Error::Server { output, report });
                }
            }
            stopped.map_err(run::Error::ShutdownFire)?;
            Ok(outcome)
        })
        .map_err(run::Error::Deadline)?
    }
}
