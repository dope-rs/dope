use std::{env, io, io::Write, os::unix::process::ExitStatusExt, process, time};

use dope_core::{Errno, dope_sys::thread};
use dope_runtime::process::{
    STACK,
    control::{Main, Outcome, WaitError},
};

use crate::harness::sealed;

pub mod deadline;
mod state;

#[derive(Debug)]
pub enum ChildError {
    Process(io::Error),
    Register(libc::c_int),
    Selector,
    Status(process::Output),
}

pub trait Entry {
    extern "C" fn run();
}

pub enum Child {
    Success,
    Watchdog,
}

impl Child {
    pub fn try_run(name: &str) -> Result<bool, ChildError> {
        Self::Success.try_launch(name)
    }

    pub fn try_main<E: Entry>(name: &str) -> Result<(), ChildError> {
        if Self::try_run(name)? {
            sealed::on_exit::<E>().map_err(ChildError::Register)?;
        }
        Ok(())
    }

    pub fn try_watchdog(name: &str) -> Result<bool, ChildError> {
        Self::Watchdog.try_launch(name)
    }

    fn try_launch(self, name: &str) -> Result<bool, ChildError> {
        use std::thread;

        const MARK: &str = "dope-test-child";
        let worker = thread::current();
        if worker.name() != Some(name) && worker.name() != Some("main") {
            return Err(ChildError::Selector);
        }
        let cli = clap::Command::new("dope-test")
            .arg(clap::arg!(--skip <MARK>))
            .arg(clap::arg!(--exact))
            .arg(clap::arg!(<filter>))
            .arg(clap::arg!(-Z <MODE>).value_parser(["unstable-options"]))
            .arg(clap::arg!(--"force-run-in-process"))
            .disable_help_flag(true)
            .try_get_matches();
        if cli.is_ok_and(|m| {
            m.get_flag("exact")
                && m.get_one::<String>("skip").is_some_and(|arg| arg == MARK)
                && m.get_one::<String>("filter").is_some_and(|arg| arg == name)
        }) {
            io::stderr()
                .write_all(MARK.as_bytes())
                .map_err(ChildError::Process)?;
            return Ok(true);
        }

        let mut child = process::Command::new(env::current_exe().map_err(ChildError::Process)?);
        child.args(["--skip", MARK, "--exact", name]);
        if worker.name() == Some("main") {
            child.args(["-Z", "unstable-options", "--force-run-in-process"]);
        }
        let output = child.output().map_err(ChildError::Process)?;
        let passed = match self {
            Self::Watchdog => output.status.signal() == Some(libc::SIGKILL),
            Self::Success => output.status.success(),
        };
        if passed && output.stderr.starts_with(MARK.as_bytes()) {
            Ok(false)
        } else {
            Err(ChildError::Status(output))
        }
    }
}

pub struct Deadline<'scope> {
    worker: Option<(Main, thread::Join<'scope, Outcome<(), WaitError>>)>,
}

impl Deadline<'_> {
    /// Keeps the timeout worker owned until the callback has returned and cancelled it.
    pub fn with<R>(
        duration: time::Duration,
        run: impl for<'scope> FnOnce(&mut Deadline<'scope>) -> R,
    ) -> Result<R, deadline::Error> {
        let deadline = time::Instant::now()
            .checked_add(duration)
            .ok_or(deadline::Error::Overflow { duration })?;
        let (cancel, worker) = Main::try_pair().map_err(deadline::Error::Create)?;
        thread::Join::scope(
            move || {
                worker.run(|source| match source.control().wait_until(deadline) {
                    Err(WaitError::Timeout { .. }) => sealed::terminate(),
                    result => result,
                })
            },
            STACK,
            |join| {
                let mut watchdog = Deadline {
                    worker: Some((cancel, join)),
                };
                let result = run(&mut watchdog);
                watchdog.disarm().map(|()| result)
            },
        )
        .map_err(deadline::Error::Start)?
    }

    /// Cancels and joins this watchdog once, before returning to its caller.
    pub fn disarm(&mut self) -> Result<(), deadline::Error> {
        let Some((cancel, join)) = self.worker.take() else {
            return Ok(());
        };
        let stopped = cancel.stop();
        let outcome = join.finish();
        match (stopped, outcome) {
            (Ok(_), Outcome::Done(())) => Ok(()),
            (Err(cancel), Outcome::Done(())) => Err(deadline::Error::Cancel(cancel)),
            (stopped, Outcome::Failed { output, report }) => Err(deadline::Error::Worker {
                cancel: stopped.err(),
                output,
                report,
            }),
        }
    }
}

#[derive(Debug)]
pub enum Error {
    Limit(Errno),
    Signal(Errno),
    Both { limit: Errno, signal: Errno },
}

/// A process-local file-size ceiling for an isolated test child.
#[must_use = "keep the process resource limit active until the guarded operation ends"]
pub struct Limit<F: FnOnce(Result<(), Error>)>(Option<(state::State, F)>);

impl<F: FnOnce(Result<(), Error>)> Limit<F> {
    pub fn try_zero(report: F) -> Result<Self, Error> {
        Ok(Self(Some((state::State::try_zero()?, report))))
    }

    /// Restores now, returning the exact result instead of calling the observer.
    pub fn try_restore(mut self) -> Result<(), Error> {
        self.0
            .take()
            .map_or(Ok(()), |(state, _report)| state.try_reset())
    }
}

impl<F: FnOnce(Result<(), Error>)> Drop for Limit<F> {
    fn drop(&mut self) {
        if let Some((state, report)) = self.0.take() {
            report(state.try_reset());
        }
    }
}
