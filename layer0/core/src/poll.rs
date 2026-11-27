use dope_kqueue::{Completion, Keyed};
use dope_sys::{
    Buffer as _,
    engine::life::Resolver as _,
    io::{
        fd::Fd as _,
        reactor::{
            complete::{self, Capture as _},
            ready::{Backend as _, store::State as _},
        },
        socket::{self, Prepare as _},
    },
    probe::Stopped,
    table::{
        Files as _,
        token::host::{Drain as _, Flight as _},
    },
};
use o3::mem::slot;

use crate::{
    Backend, Errno,
    driver::{
        life::native::{
            self,
            host::{Trace, poll::events},
            resolver::Resolver,
        },
        receive::tokens,
        result::poll::{self, fault},
        retained::flight,
        route::{self, kind},
    },
    io::{self, event::net::connect, fd::handles, outputs},
};

type Buffer<'d> = tokens::Token<'d>;
pub(crate) type Rejected<'d> = Stopped<Option<Buffer<'d>>, fault::Fault>;
type State = Completion<events::Context<Backend>, crate::Buffer>;

impl From<native::host::poll::Failure> for poll::Failure {
    fn from(error: native::host::poll::Failure) -> Self {
        Self::Native(poll::Error::from_backend(error))
    }
}

pub(crate) struct Mismatch<'d> {
    pub(crate) bound: flight::Complete<'d>,
    pub(crate) expected: kind::Native,
    pub(crate) observed: kind::Native,
}

impl<'d, C: kind::Flight> TryFrom<flight::Complete<'d>> for flight::Complete<'d, C> {
    type Error = Mismatch<'d>;

    fn try_from(bound: flight::Complete<'d>) -> Result<Self, Self::Error> {
        let observed = bound.kind();
        if observed != C::FLIGHT {
            return Err(Mismatch {
                bound,
                expected: C::FLIGHT,
                observed,
            });
        }
        Ok(bound.bind(kind::Witness::NEW))
    }
}

pub(crate) fn mismatched(key: flight::raw::Echo, cause: Mismatch<'_>) -> fault::Fault {
    let Mismatch {
        bound,
        expected,
        observed,
    } = cause;
    fault::Fault {
        observation: fault::Observation::new(
            Trace::<Backend>::operation(fault::Echo::new(key)).into(),
        ),
        subject: fault::Subject::Target(bound.complete().into_token()),
        violation: fault::Violation::Operation { expected, observed },
    }
}

pub(crate) fn dispose<'d, S, R, Report: io::Report>(
    root: &mut Resolver<'_, 'd, Report, S>,
    key: flight::raw::Echo,
    state: State,
    result: Result<R, fault::Fault>,
) -> Result<R, Rejected<'d>> {
    let echo = fault::Echo::new(key);
    let driver = root.lifecycle.local.driver;
    let (buffer, report) = match state {
        Completion::AcceptSuccess { accepted, flow } => (
            None,
            io::Reclaimed::Accept {
                echo,
                result: Ok(driver.descriptors().abandon(accepted)),
                flow,
            },
        ),
        Completion::AcceptFailure { failure, flow } => (
            None,
            io::Reclaimed::Accept {
                echo,
                result: Err(failure),
                flow,
            },
        ),
        Completion::RecvData { flow, buffer } => {
            let len = buffer.len();
            (
                Some(tokens::Token::received(buffer, driver)),
                io::Reclaimed::Recv {
                    echo,
                    result: Ok(len),
                    flow,
                },
            )
        }
        Completion::RecvControl { result, flow } => (
            None,
            io::Reclaimed::Recv {
                echo,
                result: result.map(|()| 0),
                flow,
            },
        ),
        Completion::Send { result } => (None, io::Reclaimed::Send { echo, result }),
        Completion::Connect { result } => (
            None,
            io::Reclaimed::Connect {
                echo,
                result: result.map_err(connect::Error::Connect),
            },
        ),
        Completion::Create { slot, result } => {
            let (result, close) = match result {
                Ok(handle) => (
                    Ok(()),
                    Some(Backend::close::<Errno>(Backend::into_fd(handle))),
                ),
                Err(error) => (Err(io::socket::Create::from_native(error)), None),
            };
            (
                None,
                io::Reclaimed::Socket {
                    echo,
                    slot: slot.physical(),
                    result,
                    close,
                },
            )
        }
        Completion::Open { result } => {
            let (result, close) = match result {
                Ok(fd) => (Ok(()), Some(Backend::close::<Errno>(fd))),
                Err(errno) => (Err(errno), None),
            };
            (
                None,
                io::Reclaimed::Open {
                    echo,
                    result,
                    close,
                },
            )
        }
        Completion::Write { result } => (None, io::Reclaimed::Write { echo, result }),
        Completion::Read { result } => (None, io::Reclaimed::Read { echo, result }),
        Completion::Sync { result } => (None, io::Reclaimed::Sync { echo, result }),
    };
    let result = match result {
        Ok(value) => {
            if let Some(buffer) = buffer {
                buffer.release(&mut root.lifecycle.local);
            }
            Ok(value)
        }
        Err(cause) => Err(Stopped {
            state: buffer,
            cause,
        }),
    };
    root.retire();
    root.lifecycle.report.report(report);
    result
}

pub(crate) fn created<'event, 'd, S, Report: io::Report>(
    root: &mut Resolver<'_, 'd, Report, S>,
    key: flight::raw::Echo,
    target: route::Erased<'d, kind::Socket>,
    slot: handles::OutboundSlot,
    result: Result<<Backend as socket::Prepare>::Handle, socket::Create>,
    output: slot::Vacant<'event, io::Event<'d>>,
) -> Result<slot::Occupied<'event, io::Event<'d>>, Rejected<'d>> {
    let driver = root.lifecycle.local.driver;
    let creation = match driver.descriptors().creation(target) {
        Some(creation) if creation.as_ref().physical() == slot.physical() => creation,
        creation => {
            let resolved = creation
                .as_ref()
                .map(|creation| creation.as_ref().physical());
            if let Some(creation) = creation {
                driver.descriptors().fail_create(creation);
            }
            let failure = fault::Fault {
                observation: fault::Observation::new(
                    Trace::<Backend>::creation(fault::Echo::new(key), slot.physical(), resolved)
                        .into(),
                ),
                subject: fault::Subject::Target(target.into_token()),
                violation: fault::Violation::Slot,
            };
            return dispose(root, key, Completion::Create { slot, result }, Err(failure));
        }
    };
    let handle = match result {
        Ok(handle) => handle,
        Err(error) => {
            driver.descriptors().fail_create(creation);
            return Ok(output.insert(outputs::socket_error(
                target,
                io::socket::Create::from_native(error),
            )));
        }
    };
    if let Err(cause) = root
        .lifecycle
        .local
        .backend
        .state_mut()
        .edit()
        .files
        .install(slot.into(), handle)
    {
        driver.descriptors().fail_create(creation);
        root.retire();
        root.lifecycle.report.report(io::Reclaimed::Socket {
            echo: fault::Echo::new(key),
            slot: slot.physical(),
            result: Ok(()),
            close: None,
        });
        return Err(Stopped {
            state: None,
            cause: fault::Fault {
                observation: fault::Observation::new(
                    Trace::<Backend>::creation(
                        fault::Echo::new(key),
                        slot.physical(),
                        Some(slot.physical()),
                    )
                    .into(),
                ),
                subject: fault::Subject::Target(target.into_token()),
                violation: fault::Violation::Install(cause),
            },
        });
    }
    Ok(output.insert(outputs::socket(target, creation, driver)))
}

pub(crate) fn reclaim<'d, S, Report: io::Report>(
    root: &mut Resolver<'_, 'd, Report, S>,
    entry: complete::Dequeued<dope_kqueue::Event<events::Context<Backend>, crate::Buffer>>,
) -> Result<(), fault::Fault> {
    let (complete::Dequeued::Emit(done) | complete::Dequeued::Reclaim(done)) = entry;
    let Some(Keyed { ud: key, state }) = done.0 else {
        root.retire();
        root.lifecycle.shutdown();
        return Ok(());
    };
    let driver = root.lifecycle.local.driver;
    let drain = flight::Drain::new(root.lifecycle.local.flights, driver);
    let mut result = Ok(());
    match &state {
        Completion::AcceptSuccess { flow, .. }
        | Completion::AcceptFailure { flow, .. }
        | Completion::RecvData { flow, .. }
        | Completion::RecvControl { flow, .. } => {
            if let Some(bound) = drain.bind(key) {
                bound.end(*flow);
            }
        }
        Completion::Create { slot, .. } => {
            if let Some(bound) = drain.bind(key) {
                match flight::Complete::<kind::Socket>::try_from(bound) {
                    Ok(bound) => {
                        let target = bound.target(kind::Witness::<kind::Socket>::NEW);
                        let creation = driver.descriptors().creation(target);
                        bound.finish();
                        let resolved = creation
                            .as_ref()
                            .map(|creation| creation.as_ref().physical());
                        if resolved != Some(slot.physical()) {
                            result = Err(fault::Fault {
                                observation: fault::Observation::new(
                                    Trace::<Backend>::creation(
                                        fault::Echo::new(key),
                                        slot.physical(),
                                        resolved,
                                    )
                                    .into(),
                                ),
                                subject: fault::Subject::Target(target.into_token()),
                                violation: fault::Violation::Slot,
                            });
                        }
                        if let Some(creation) = creation {
                            driver.descriptors().fail_create(creation);
                        }
                    }
                    Err(cause) => result = Err(mismatched(key, cause)),
                }
            }
        }
        Completion::Send { .. }
        | Completion::Connect { .. }
        | Completion::Open { .. }
        | Completion::Write { .. }
        | Completion::Read { .. }
        | Completion::Sync { .. } => {
            if let Some(bound) = drain.bind(key) {
                bound.finish();
            }
        }
    }
    match dispose(root, key, state, result) {
        Ok(()) => Ok(()),
        Err(Stopped { state, cause }) => {
            if let Some(buffer) = state {
                buffer.release(&mut root.lifecycle.local);
            }
            Err(cause)
        }
    }
}
