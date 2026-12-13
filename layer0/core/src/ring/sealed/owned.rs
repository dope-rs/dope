use std::os::fd::{FromRawFd, OwnedFd};

use dope_sys::{
    Errno,
    io::{
        fd::Fd,
        reactor::event::{Reclaimed, Report, fault, kind::Native},
    },
};

use crate::{
    Backend, Reported,
    io::fd::access::Access,
    ring::{
        Decoded,
        sealed::packet::{Opened, Rejected},
    },
};

pub(super) fn decode(origin: Opened) -> Decoded<OwnedFd> {
    let result = origin
        .outcome()
        .bytes()
        .map_err(fault::Violation::Outcome)?;
    // SAFETY: this is the original unconsumed native result.
    Ok(match result {
        Ok(value) => Ok(unsafe { OwnedFd::from_raw_fd(value.get() as i32) }),
        Err(errno) => Err(errno),
    })
}

pub(super) fn discard<'d>(
    packet: Rejected<'_, 'd>,
    fds: &Access<'d>,
    report: &mut impl Report<Event = Reported>,
) {
    let echo = fault::Echo::new(packet.key());
    let flow = packet.flow();
    let event = match packet.producer() {
        Some(Native::Open | Native::AcceptFd) => {
            let Ok(Ok(file)) = packet.opened() else {
                return;
            };
            Reclaimed::Open {
                echo,
                result: Ok(()),
                close: Some(<Backend as Fd>::close::<Errno>(file)),
                flow,
            }
        }
        Some(Native::Accept) => {
            let Ok(Ok(accepted)) = packet.accepting(fds) else {
                return;
            };
            Reclaimed::Accept {
                echo,
                result: Ok(fds.abandon(accepted)),
                flow,
            }
        }
        _ => return,
    };
    report.report(event);
}
