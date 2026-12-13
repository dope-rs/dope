use dope_sys::{
    Errno,
    engine::Port,
    io::{
        fd::Fd,
        reactor::{
            complete::{Decode, Dequeued, flags::Flow},
            event::{self, Connect, fault, kind},
        },
    },
    ring::cqe::outcome::Returned,
};

use crate::{
    Backend, Fault, Reported, Token,
    ring::{
        parts::Parts,
        sealed::{
            Loan,
            packet::{Bound, FileKind, actions::Selection},
        },
    },
};

fn reclaim_fd<Op: FileKind>(
    report: &mut impl event::Report<Event = Reported>,
    bound: Bound<'_, '_, kind::Witness<Op>>,
) -> Result<Reported, Fault> {
    let proof = bound.kind;
    let raw = bound.packet.parts.raw;
    let (flight, flow, opened) = bound.opened()?;
    let subject = fault::Subject::Target(flight.target(proof).into_token());
    let echo = fault::Echo::new(flight.end(flow));
    let (result, close) = match opened {
        Ok(file) => (Ok(()), Some(<Backend as Fd>::close::<Errno>(file))),
        Err(errno) => (Err(errno), None),
    };
    let event = event::Reclaimed::Open {
        echo,
        result,
        close,
        flow,
    };
    if let Some(Err(errno)) = close {
        report.report(event);
        return Err(Parts { raw }.reject(subject, fault::Violation::Cleanup(errno)));
    }
    Ok(event)
}

pub(in crate::ring::sealed) fn complete<'d, const RESUME: bool>(
    loan: &mut Loan<'_, 'd, impl event::Report<Event = Reported>>,
    bound: Bound<'_, 'd>,
    selected: &mut Selection<'d>,
) -> Result<(), Fault> {
    let Bound {
        mut packet,
        flight,
        kind,
    } = bound;
    if matches!(
        &packet.local,
        Some(Dequeued::Reclaim(extra)) if <crate::Ring as Port<Token>>::is_terminal(extra)
    ) {
        flight.end(Flow::Last);
        return Ok(());
    }
    let event = match kind.into() {
        kind::Shape::Socket(proof) => {
            let creation = match loan.fds.creation(flight.target(proof)) {
                Some(creation) => creation,
                None => return Err(packet.parts.reject_bound(flight, fault::Violation::Slot)),
            };
            let outcome = match packet.get_mut().created(&creation) {
                Ok(outcome) => outcome,
                Err(cause) => {
                    loan.fds.fail_create(creation);
                    return Err(packet.parts.reject_bound(flight, cause));
                }
            };
            let echo = fault::Echo::new(flight.end(Flow::Last));
            let slot = *creation.as_ref();
            let result = match outcome {
                Ok(()) => {
                    loan.fds.reclaim(creation);
                    Ok(())
                }
                Err(errno) => {
                    loan.fds.fail_create(creation);
                    Err(errno)
                }
            };
            event::Reclaimed::Socket {
                echo,
                slot: slot.into(),
                result,
                close: None,
            }
        }
        kind::Shape::Open(proof) => reclaim_fd(
            loan.report,
            Bound {
                packet,
                flight,
                kind: proof,
            },
        )?,
        kind::Shape::AcceptFd(proof) => reclaim_fd(
            loan.report,
            Bound {
                packet,
                flight,
                kind: proof,
            },
        )?,
        kind::Shape::Accept(_) => {
            let outcome = match packet.get_mut().accepting(&loan.fds) {
                Ok(outcome) => outcome,
                Err(cause) => return Err(packet.parts.reject_bound(flight, cause)),
            };
            let flow = packet.parts.flow();
            let echo = fault::Echo::new(flight.end(flow));
            let result = match outcome {
                Ok(accepted) => Ok(loan.fds.abandon(accepted)),
                Err(error) => Err(error),
            };
            event::Reclaimed::Accept { echo, result, flow }
        }
        kind::Shape::Recv(_) => {
            if RESUME
                && matches!(
                    &packet.local,
                    Some(Dequeued::Emit(extra)) if <crate::Ring as Port<Token>>::is_terminal(extra)
                )
            {
                flight.end(Flow::Last);
                return Ok(());
            }
            let empty = selected.0.is_none();
            let outcome = match packet.parts.raw.outcome.decode() {
                Decode::Value(value) => {
                    if (value.get() == 0) != empty {
                        return Err(packet.parts.reject_bound(flight, fault::Violation::Buffer));
                    }
                    Ok(value)
                }
                Decode::Error(errno) => {
                    if !empty {
                        return Err(packet.parts.reject_bound(flight, fault::Violation::Buffer));
                    }
                    Err(errno)
                }
                Decode::Invalid(invalid) => {
                    return Err(packet.parts.reject_bound(
                        flight,
                        fault::Violation::Outcome(Returned::invalid(invalid)),
                    ));
                }
            };
            let flow = packet.parts.flow();
            let echo = fault::Echo::new(flight.end(flow));
            let result = outcome.map(|value| value.get() as usize);
            selected.release(loan.backend, loan.fds.as_ref());
            event::Reclaimed::Recv { echo, result, flow }
        }
        kind::Shape::Send(_) | kind::Shape::SendOwned(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.bytes())?;
            event::Reclaimed::Send { echo, result }
        }
        kind::Shape::Poll(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.poll())?;
            event::Reclaimed::Poll { echo, result }
        }
        kind::Shape::Write(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.bytes())?;
            event::Reclaimed::Write { echo, result }
        }
        kind::Shape::Read(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.bytes())?;
            event::Reclaimed::Read { echo, result }
        }
        kind::Shape::Connect(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.unit())?;
            event::Reclaimed::Connect {
                echo,
                result: result.map_err(Connect::Connect),
            }
        }
        kind::Shape::Sync(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.unit())?;
            event::Reclaimed::Sync { echo, result }
        }
        kind::Shape::Tuning(_) => {
            let (echo, result) = packet.ended(flight, packet.parts.unit())?;
            event::Reclaimed::Tuning { echo, result }
        }
    };
    loan.report.report(event);
    Ok(())
}
