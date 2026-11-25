use std::mem;

use dope_core::{
    driver::{
        self, result::SubmitCause, retained::flight, route, route::Identity, schedule::clock,
    },
    io::{
        event::net::{connect, send::Completion, socket},
        fd::handles,
        socket::Prepared,
        transfer,
    },
};

use dope_net::link::egress::data;
use crate::network::connection::oneshot::{Error, Request, phase};
use crate::network::connection::oneshot::phase::Phase;
use crate::network::connection::oneshot::states::{Connecting, Sending};
use crate::network::wire::send::{Plain, Submitted};
use crate::network::wire::send::raw::Payload as _;

/// The route slab retains this cell in place until terminal completion or quiescence.
/// Only `phase` moves during an operation; CONNECT borrows the inline address.
pub(in crate::network::connection::oneshot) struct Cell<'d, A: 'd, P: Prepared, B: 'd> {
    pub(in crate::network::connection::oneshot) authority: Option<A>,
    address: P,
    pub(in crate::network::connection::oneshot) phase: phase::Phase<'d>,
    payload: B,
    offset: usize,
}

impl<'d, A: 'd, P, B: 'd> Cell<'d, A, P, B>
where
    P: Prepared,
    B: data::raw::StableOwner<'d>,
{
    pub(in crate::network::connection::oneshot) fn new(
        req: Request<'d, A, P, B>,
        socket: handles::Creation<'d>,
    ) -> (Self, clock::Deadline<'d>) {
        (
            Self {
                authority: Some(req.authority),
                address: req.address,
                phase: Phase::creating(socket, req.options, req.send_window),
                payload: req.payload,
                offset: 0,
            },
            req.connect_deadline,
        )
    }

    pub(in crate::network::connection::oneshot) fn socket<ID: Identity>(
        &mut self,
        done: socket::Completion<'d>,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> phase::Socket<'d> {
        let current = mem::replace(&mut self.phase, Phase::Retired);
        let (phase, progress) = current.socket(
            done,
            &self.address,
            target,
            slots,
            driver,
            self.authority.is_none(),
        );
        self.phase = phase;
        progress
    }

    pub(in crate::network::connection::oneshot) fn connect<ID: Identity>(
        &mut self,
        done: connect::Completion<'d>,
        now: clock::Moment<'d>,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<phase::Progress<'d>, connect::Completion<'d>> {
        use phase::Progress;

        let current = mem::replace(&mut self.phase, Phase::Retired);
        let progress = match current {
            Phase::Connecting(Connecting {
                pending,
                send_window: window,
            }) => {
                let (fd, outcome) = match pending.complete(done) {
                    Ok(done) => done,
                    Err(cause) => {
                        let (pending, done) = cause.into_parts();
                        self.phase = Phase::Connecting(Connecting {
                            pending,
                            send_window: window,
                        });
                        return Err(done);
                    }
                };
                match outcome {
                    Ok(()) if self.authority.is_none() => Progress::Cancelled(fd),
                    Ok(()) => match now.try_add(window) {
                        Ok(until) => {
                            let sent = self.submit(fd, target, slots, driver);
                            Progress::Connected(until, sent)
                        }
                        Err(range) => Progress::Failed(Error::SendDeadlineOverflow(range), fd),
                    },
                    Err(error) => Progress::Failed(error.into(), fd),
                }
            }
            phase => {
                self.phase = phase;
                return Err(done);
            }
        };
        Ok(progress)
    }

    pub(in crate::network::connection::oneshot) fn retry<ID: Identity>(
        &mut self,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> phase::Retry<'d> {
        use phase::Retry;

        let current = mem::replace(&mut self.phase, Phase::Retired);
        let (phase, progress) = match current {
            Phase::ConnectRetry(retry) => {
                let (phase, progress) = retry.submit(&self.address, target, slots, driver);
                (phase, Retry::Connect(progress))
            }
            Phase::SendRetry(fd) => {
                return Retry::Send(self.submit(fd, target, slots, driver));
            }
            phase => (phase, Retry::Idle),
        };
        self.phase = phase;
        progress
    }

    pub(in crate::network::connection::oneshot) fn send<ID: Identity, K: route::Selection>(
        &mut self,
        done: Completion<'d, K>,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<phase::SendProgress<'d>, Completion<'d, K>> {
        let phase = mem::replace(&mut self.phase, Phase::Retired);
        let tx = match phase {
            Phase::Sending(tx) if tx.flight.matches(done.token()) => tx,
            phase => {
                self.phase = phase;
                return Err(done);
            }
        };
        let Sending {
            fd,
            flight,
            bytes: bound,
        } = tx;
        drop(flight);
        let progress = match done.outcome() {
            Ok(bytes) => {
                if bytes.is_zero() || bytes > transfer::Len::from_nonzero(bound) {
                    return Ok(phase::SendProgress::Failed(
                        Error::SendAmount {
                            observed: bytes,
                            submitted: bound,
                        },
                        fd,
                    ));
                }
                self.offset += bytes.into_raw();
                if self.authority.is_none() {
                    phase::SendProgress::Cancelled(fd)
                } else {
                    self.submit(fd, target, slots, driver)
                }
            }
            Err(errno) => phase::SendProgress::Failed(Error::Send(errno), fd),
        };
        Ok(progress)
    }

    fn submit<ID: Identity>(
        &mut self,
        fd: handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
        slots: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> phase::SendProgress<'d> {
        // SAFETY: only this cell's matching flight advances offset, by at most
        // its submitted prefix. StableOwner retains the same immutable backing.
        let tail = unsafe { self.payload.as_ref().get_unchecked(self.offset..) };
        let plain = Plain::proven(tail);
        // SAFETY: Io binds this installed pool to the driver. Its resident Cell
        // retains the immutable StableOwner suffix and descriptor until this
        // exact flight completes or quiescence permits finalization.
        match unsafe { plain.submit(&fd, target, slots, driver.reborrow()) } {
            Ok(None) => phase::SendProgress::Complete(fd),
            Ok(Some(Submitted { bytes, flight })) => {
                self.phase = Phase::Sending(Sending { fd, flight, bytes });
                phase::SendProgress::Submitted
            }
            Err(error) => match error.cause() {
                SubmitCause::Full => {
                    self.phase = Phase::SendRetry(fd);
                    phase::SendProgress::Retry(error)
                }
                SubmitCause::IdentityExhausted => {
                    phase::SendProgress::Failed(Error::Submit(error), fd)
                }
            },
        }
    }
}
