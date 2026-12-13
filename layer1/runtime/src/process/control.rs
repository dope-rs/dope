use dope_core::{dope_sys::engine::register, executor};
use std::{
    cell, convert, marker, mem,
    os::fd::{self, AsFd as _},
    time,
};

use dope_core::{
    Backend, Errno,
    dope_sys::io::{
        fd::Fd as _,
        poll::{self, Poll as _},
        socket::{How, Socket, record},
    },
};
use o3::base::marker::ThreadBound;

use crate::process::{self, failure::bus};

#[derive(Debug)]
pub enum WaitError {
    Poll(Errno),
    Read(bus::Read),
    Event(bus::Event),
    Timeout {
        timeout: time::Duration,
        elapsed: time::Duration,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct Control<'a> {
    fd: fd::BorrowedFd<'a>,
    _thread: ThreadBound,
}

pub(crate) fn pair() -> Result<(Main, fd::OwnedFd), record::Error> {
    let (left, right) = Backend::pair()?;
    Ok((Main(left, marker::PhantomData), right))
}

#[derive(Debug)]
pub struct Main(fd::OwnedFd, marker::PhantomData<cell::Cell<()>>);

pub struct Worker(Reports<Native>);

struct Native(fd::OwnedFd);

pub trait Publish {
    fn record(&self, event: bus::Event) -> Result<(), bus::Fault>;
}

pub struct Reports<S> {
    sink: S,
    phase: cell::Cell<Phase>,
}

#[derive(Debug)]
pub enum Outcome<T, E> {
    Done(T),
    Failed {
        output: Result<T, E>,
        report: bus::Report,
    },
}

#[derive(Clone, Copy)]
enum Phase {
    New,
    Installed,
    Failed,
    Fault(bus::Fault),
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::process) struct Tx<'a>(
    &'a Reports<Native>,
    marker::PhantomData<fn(&'a ()) -> &'a ()>,
);

/// Selects the worker event sequence from its `Plain` or `Gated` entry type.
pub(in crate::process) trait Mode {
    /// Whether the worker publishes application ready and drained events.
    const GATED: bool;
}

/// Retains whether shutdown was requested before application ready.
#[derive(Clone, Copy)]
pub(in crate::process) enum Readiness {
    Required,
    Cancelled,
}

impl Main {
    pub fn try_pair() -> Result<(Self, Worker), record::Error> {
        let (main, right) = pair()?;
        Ok((main, Worker(Reports::new(Native(right)))))
    }

    pub(in crate::process) fn recv(&self) -> Result<bus::Event, bus::Read> {
        let mut byte = [0];
        loop {
            match Backend::recv::<0, Errno>(self.0.as_fd(), &mut byte) {
                Ok(bytes) => {
                    return match bytes.first() {
                        Some(value) => bus::Event::decode(*value).map_err(bus::Read::Event),
                        None => Err(bus::Read::Closed),
                    };
                }
                Err(error) if error.is_intr() => continue,
                Err(error) => return Err(bus::Read::Syscall(error)),
            }
        }
    }

    pub(crate) fn duplicate(&self) -> Result<Self, Errno> {
        Backend::duplicate(self.0.as_fd()).map(|fd| Self(fd, marker::PhantomData))
    }

    pub fn request(&self) -> Result<(), Errno> {
        shutdown(self.0.as_fd())
    }

    pub fn stop(self) -> Result<Self, Errno> {
        self.request()?;
        Ok(self)
    }

    pub fn wait_ready(&self, timeout: time::Duration) -> Result<(), WaitError> {
        wait(self.0.as_fd(), time::Instant::now(), timeout)?;
        match self.recv().map_err(WaitError::Read)? {
            bus::Event::Installed => Ok(()),
            event => Err(WaitError::Event(event)),
        }
    }

    pub fn wait_done(&self, timeout: time::Duration) -> Result<(), WaitError> {
        wait(self.0.as_fd(), time::Instant::now(), timeout)?;
        match self.recv().map_err(WaitError::Read)? {
            bus::Event::Done | bus::Event::Failed => Ok(()),
            event => Err(WaitError::Event(event)),
        }
    }

    pub fn run<R>(
        self,
        timeout: time::Duration,
        run: impl FnOnce() -> R,
    ) -> (Result<R, WaitError>, Result<Self, Errno>) {
        let output = self.wait_ready(timeout).map(|()| run());
        (output, self.stop())
    }
}

impl fd::AsFd for Main {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl executor::Startup for &Main {
    type Error = convert::Infallible;
    type Target = convert::Infallible;

    fn failed(target: &Self::Target) {
        match *target {}
    }
}

/// Observes terminal shutdown without consuming lifecycle records.
impl executor::Source for &Main {
    const INTEREST: register::Interest = register::Interest::Closed;
}

fn wait(
    fd: fd::BorrowedFd<'_>,
    started: time::Instant,
    timeout: time::Duration,
) -> Result<(), WaitError> {
    let mut entries = [poll::Entry::readable(fd)];
    let mut elapsed = started.elapsed();
    loop {
        let left = timeout.saturating_sub(elapsed);
        let millis = left.as_millis() + u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
        match Backend::wait::<_, Errno>(&mut entries, millis.min(i32::MAX as u128) as i32) {
            Ok(events) if events.count() != 0 => return Ok(()),
            Err(error) if !error.is_intr() => return Err(WaitError::Poll(error)),
            Ok(_) | Err(_) => elapsed = started.elapsed(),
        }
        if elapsed >= timeout {
            return Err(WaitError::Timeout { timeout, elapsed });
        }
    }
}

impl<'a> Control<'a> {
    pub(in crate::process) const fn new(fd: fd::BorrowedFd<'a>) -> Self {
        Self {
            fd,
            _thread: ThreadBound::NEW,
        }
    }

    pub fn stopped(&self) -> Result<bool, Errno> {
        match Backend::recv_now::<Errno>(self.fd, &mut [0]) {
            Ok(_) => Ok(true),
            Err(error) if error.is_block() => Ok(false),
            Err(error) if error.is_intr() => {
                let mut entries = [poll::Entry::readable(self.fd)];
                match Backend::wait::<_, Errno>(&mut entries, 0) {
                    Ok(events) => Ok(events.count() != 0),
                    Err(error) if error.is_intr() => Ok(false),
                    Err(error) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }

    pub fn wait_until(&self, deadline: time::Instant) -> Result<(), WaitError> {
        let started = time::Instant::now();
        wait(
            self.fd,
            started,
            deadline.saturating_duration_since(started),
        )
    }
}

impl fd::AsFd for Control<'_> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.fd
    }
}

fn shutdown(socket: fd::BorrowedFd<'_>) -> Result<(), Errno> {
    loop {
        match Backend::shutdown::<Errno>(socket, How::WRITE) {
            Err(error) if error.is_intr() => continue,
            result => return result,
        }
    }
}

impl Worker {
    pub fn run<T, E>(
        self,
        run: impl for<'a> FnOnce(process::Shutdown<'a>) -> Result<T, E>,
    ) -> Outcome<T, E> {
        let output = run(process::Shutdown::new(self.tx()));
        self.0.finish(output)
    }

    pub(in crate::process) const fn tx(&self) -> Tx<'_> {
        Tx(&self.0, marker::PhantomData)
    }
}

impl<S: Publish> Reports<S> {
    pub fn new(sink: S) -> Self {
        Self {
            sink,
            phase: cell::Cell::new(Phase::New),
        }
    }

    pub fn finish<T, E>(self, output: Result<T, E>) -> Outcome<T, E> {
        let event = if output.is_ok() {
            bus::Event::Done
        } else {
            bus::Event::Failed
        };
        self.publish(event);
        match (output, self.phase.get()) {
            (Ok(value), Phase::New | Phase::Installed) => Outcome::Done(value),
            (output, phase) => Outcome::Failed {
                output,
                report: match phase {
                    Phase::Fault(fault) => bus::Report::Failed(fault),
                    Phase::New | Phase::Installed | Phase::Failed => bus::Report::Clean,
                },
            },
        }
    }

    /// Publishes worker installation once across every session of this exact peer.
    pub fn publish(&self, event: bus::Event) {
        use bus::Event;

        match (self.phase.get(), event) {
            (Phase::Failed | Phase::Fault(_), _) | (Phase::Installed, Event::Installed) => return,
            (Phase::New, Event::Installed) => self.phase.set(Phase::Installed),
            (_, Event::Failed) => self.phase.set(Phase::Failed),
            (_, Event::Ready | Event::Drain | Event::Done) => {}
        }
        if let Err(fault) = self.sink.record(event) {
            self.phase.set(Phase::Fault(fault));
        }
    }
}

impl Publish for Native {
    fn record(&self, event: bus::Event) -> Result<(), bus::Fault> {
        let result = loop {
            match Backend::send_quiet::<Errno>(self.0.as_fd(), &[event.encode()]) {
                Ok([_]) => break Ok(()),
                Ok(bytes) => {
                    break Err(bus::Write::Record(bus::RecordSize {
                        expected: 1,
                        actual: bytes.len(),
                    }));
                }
                Err(error) if error.is_intr() => continue,
                Err(error) => break Err(bus::Write::Syscall(error)),
            }
        };
        let shutdown = if result.is_err() || event == bus::Event::Failed {
            shutdown(self.0.as_fd()).err()
        } else {
            None
        };
        let (failure, shutdown) = match (result, shutdown) {
            (Ok(()), None) => return Ok(()),
            (Ok(()), Some(error)) => (bus::Write::Shutdown(error), None),
            (Err(failure), shutdown) => (failure, shutdown),
        };
        Err(bus::Fault {
            event,
            failure,
            shutdown,
        })
    }
}

impl<'a> Tx<'a> {
    pub(in crate::process) fn failed(self) {
        self.0.publish(bus::Event::Failed);
    }

    pub(in crate::process) fn send(self, event: bus::Event) -> Result<(), bus::Fault> {
        self.0.publish(event);
        match self.0.phase.get() {
            Phase::Fault(fault) => Err(fault),
            Phase::New | Phase::Installed | Phase::Failed => Ok(()),
        }
    }

    pub(in crate::process) fn terminal(
        self,
        _: executor::Requested<process::Shutdown<'a>>,
    ) -> Result<bus::Event, bus::Fault> {
        match self.0.phase.get() {
            Phase::Fault(failure) => Err(failure),
            Phase::Failed => Ok(bus::Event::Failed),
            Phase::New | Phase::Installed => Ok(bus::Event::Done),
        }
    }

    pub(in crate::process) fn as_fd(&self) -> fd::BorrowedFd<'a> {
        self.0.sink.0.as_fd()
    }
}

const _: () = {
    assert!(mem::size_of::<Tx<'static>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Tx<'static>>() == mem::align_of::<usize>());
};
