use crate::{
    Fault, Reported, Token,
    driver::{self, receive, retained::flight::Complete, route::Route},
    io::fd::access::Access,
    ring::{
        Engine, Pending,
        parts::Parts,
        sealed::{
            Loan, Receipt, owned,
            packet::{Bound, Packet, Rejected, Removed},
        },
    },
};
use dope_sys::{
    io::reactor::event::{Report, fault, kind::Native},
    table::token::{Codec, Decoded, host::Cancel},
};
use o3::mem::slot;

pub(in crate::ring::sealed) enum Action<'p, 'd> {
    Flight(Bound<'p, 'd>, Route),
    Framework(slot::Occupied<'p, Packet>, <Token as Codec>::Frame),
    Settled,
}

#[derive(Default)]
pub(in crate::ring::sealed) struct Selection<'d>(pub(super) Option<Pending<'d, u32>>);

impl<'d> Selection<'d> {
    pub(in crate::ring::sealed) fn release(
        &mut self,
        backend: &mut Engine,
        driver: &driver::Reference<'d>,
    ) {
        if let Some(buffer) = self.0.take() {
            backend.release(buffer);
            receive::release(*driver);
        }
    }

    fn select(&mut self, packet: &Packet, fds: &Access<'d>) -> Result<(), Fault> {
        let parts = &packet.parts;
        if let Some(bid) = parts.raw.flags.meta().buffer() {
            let len = parts.raw.outcome.raw() as u32;
            // SAFETY: the original queue uniquely transfers this BID from its paired mapping.
            self.0 = Some(match unsafe { fds.as_ref().owners().select(bid.0, len) } {
                Ok(buffer) => buffer,
                Err(error) => {
                    return Err(parts.reject_raw(fds, fault::Raw::BufferIndex(error.into())));
                }
            });
        }
        if !parts.raw.flags.is_valid() {
            return Err(parts.reject_raw(fds, fault::Raw::Flags));
        }
        Ok(())
    }

    pub(in crate::ring::sealed) fn route<'p>(
        &mut self,
        Removed(packet): Removed<'p>,
        loan: &mut Loan<'_, 'd, impl Report<Event = Reported>>,
    ) -> Result<Action<'p, 'd>, Fault> {
        let fds = &loan.fds;
        let driver = fds.as_ref();
        let token = packet.parts.raw.token;
        if let Err(cause) = self.select(&packet, fds) {
            if let Decoded::Flight(key) = token.decode() {
                owned::discard(
                    Rejected {
                        packet,
                        key,
                        _driver: driver.brand,
                    },
                    fds,
                    loan.report,
                );
            }
            return Err(cause);
        }
        let key = match token.decode() {
            Decoded::Flight(key) => key,
            Decoded::Framework(control) => return Ok(Action::Framework(packet, control)),
            Decoded::Close(returned) => {
                packet.parts.returned(returned, fds, loan.report)?;
                return Ok(Action::Settled);
            }
            Decoded::CancelFlight(key) => {
                packet
                    .parts
                    .cancel(&mut loan.backend.tuning, Cancel::Flight(key))?;
                return Ok(Action::Settled);
            }
            Decoded::CancelTuning(tune) => {
                packet
                    .parts
                    .cancel(&mut loan.backend.tuning, Cancel::Tuning(tune))?;
                return Ok(Action::Settled);
            }
            Decoded::Invalid => return Err(packet.parts.unbound()),
        };
        let receipt = Receipt {
            echo: key,
            _driver: driver.brand,
        };
        let Some(flight) = Complete::bind(loan.flights, receipt, driver) else {
            let fault = packet.parts.unbound();
            owned::discard(
                Rejected {
                    packet,
                    key,
                    _driver: driver.brand,
                },
                fds,
                loan.report,
            );
            return Err(fault);
        };
        let (kind, route) = flight.routing();
        let cause = match token.producer() {
            Some(observed) if observed != kind => {
                let fault = packet.parts.reject(
                    fault::Subject::Unbound,
                    fault::Violation::Operation {
                        expected: kind,
                        observed,
                    },
                );
                owned::discard(
                    Rejected {
                        packet,
                        key,
                        _driver: driver.brand,
                    },
                    fds,
                    loan.report,
                );
                return Err(fault);
            }
            None if matches!(kind, Native::Open | Native::Accept | Native::AcceptFd) => {
                return Err(packet.parts.unbound());
            }
            Some(Native::Open) => packet.parts.plain().err(),
            Some(Native::AcceptFd) if self.0.is_some() => Some(fault::Violation::Result),
            Some(Native::Accept) if self.0.is_some() => Some(fault::Violation::Buffer),
            _ => None,
        };
        if let Some(cause) = cause {
            let raw = packet.parts.raw;
            owned::discard(
                Rejected {
                    packet,
                    key,
                    _driver: driver.brand,
                },
                fds,
                loan.report,
            );
            return Err(Parts { raw }.reject_bound(flight, cause));
        }
        Ok(Action::Flight(
            Bound {
                packet,
                flight,
                kind,
            },
            route,
        ))
    }
}
