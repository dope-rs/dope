use std::{convert, net, time};

use dope_core::{
    dope_sys::thread,
    io::{socket, socket::Listener},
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

pub struct Pair<A = Listener> {
    bind: A,
    startup: time::Duration,
    deadline: time::Duration,
}

impl Pair {
    pub fn bind() -> Result<Self, Error> {
        Self::listen(net::SocketAddr::from(([127, 0, 0, 1], 0)))
    }

    pub fn listen(bind: net::SocketAddr) -> Result<Self, Error> {
        Listener::bind(bind).map(Self::new).map_err(Error::Bind)
    }

    pub fn addr(&self) -> net::SocketAddr {
        self.bind.local_addr()
    }

    fn split(self) -> (Pair<net::SocketAddr>, Listener) {
        let address = Pair {
            bind: self.addr(),
            startup: self.startup,
            deadline: self.deadline,
        };
        (address, self.bind)
    }

    pub fn run<S, C, R, E>(self, server: S, client: C) -> Result<R, run::Error<E>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>, Listener) -> Result<(), E> + Send,
        C: FnOnce(net::SocketAddr) -> R,
        E: Send,
    {
        let (address, listener) = self.split();
        address.execute(move |source| server(source, listener), client)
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
        let (address, _) = self.split();
        address.execute(server, client)
    }
}

impl<A> Pair<A> {
    pub fn new(bind: A) -> Self {
        Self {
            bind,
            startup: STARTUP_TIMEOUT,
            deadline: E2E_DEADLINE,
        }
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

    pub fn execute<S, C, R, E>(self, server: S, client: C) -> Result<R, run::Error<E>>
    where
        S: for<'run> FnOnce(process::Shutdown<'run>) -> Result<(), E> + Send,
        C: FnOnce(A) -> R,
        E: Send,
    {
        use crate::harness::scenario::process::Deadline;

        let Self {
            bind,
            startup,
            deadline,
        } = self;
        Deadline::with(deadline, |_guard| {
            let (main, worker) = control::Main::try_pair().map_err(run::Error::ShutdownCreate)?;
            let ((outcome, stopped), served) = thread::Join::scope(
                move || worker.run(server),
                process::STACK,
                |join| {
                    let result = main.run(startup, || client(bind));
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
