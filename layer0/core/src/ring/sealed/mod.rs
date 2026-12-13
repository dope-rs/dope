use crate::{
    Fault, Reported, Token,
    driver::{
        life::{Failure, Lifecycle, Shutdown},
        result::poll,
        retained::flight::{self, Complete, GENERATION_BITS, INDEX_BITS, Target},
        route::Control,
    },
    io::fd::access::Access,
    ring::{Engine, Grant, Terminal, parts::Parts, retire, tuning},
};

pub(crate) mod dispatch;
pub(crate) mod host;
mod owned;
pub(crate) mod packet;
use packet::{
    Packet, Removed,
    actions::{Action, Selection},
    reclaim,
};

use dope_sys::{
    engine::{Port, Publish as _, admit, register, shutdown::Cause},
    io::reactor::{
        complete::flags::Flow,
        event::{self, fault, kind},
    },
    ring::enter,
    table::token::{
        Codec, Tuning as _,
        frame::{self, Decode as _},
    },
};
use o3::{depot::arena::flight::Wire, mem::slot};
use std::mem::MaybeUninit;

pub(crate) struct Receipt<'d> {
    echo: flight::Echo,
    _driver: crate::driver::Invariant<'d>,
}

impl From<Receipt<'_>> for Wire<Target, INDEX_BITS, GENERATION_BITS> {
    fn from(receipt: Receipt<'_>) -> Self {
        receipt.echo.into()
    }
}

pub(crate) struct Loan<'a, 'd, R> {
    pub(super) backend: &'a mut Engine,
    flights: &'a flight::Installed<'d>,
    pub(crate) fds: Access<'d>,
    pub(super) report: &'a mut R,
    source: &'a mut Option<register::Source<'d>>,
    pub(super) pending: &'a mut Option<Shutdown>,
}

impl<'a, 'd, R: event::Report<Event = Reported>> Loan<'a, 'd, R> {
    pub(super) fn new(life: &'a mut Lifecycle<'d, R>) -> Self {
        Self {
            backend: life.local.backend,
            flights: &life.local.flights,
            fds: life.local.driver.descriptors(),
            report: life.report,
            source: &mut life.source,
            pending: &mut life.pending,
        }
    }

    pub(super) fn finish<const STOP: bool, const RESUME: bool>(
        &mut self,
    ) -> Result<(), Cause<poll::Cause>> {
        let view = self.fds.retirement();
        let mut queued = view.pending();
        'retire: loop {
            retire::drain(self.backend, view, queued, self.report)
                .map_err(poll::Cause::from)
                .map_err(Cause::File)?;
            self.backend
                .ring
                .submit()
                .map_err(|cause| Cause::File(cause.into()))?;
            if RESUME && !STOP {
                loop {
                    self.drain::<RESUME, false>()?;
                    let source = *self.source;
                    let (ring, tuning, auth) = self.backend.split();
                    let Some(vacancy) =
                        ring.try_idle().map_err(|cause| Cause::File(cause.into()))?
                    else {
                        continue;
                    };
                    if self.flights.is_pending() {
                        ring.try_wait(None)
                            .map_err(|cause| Cause::File(cause.into()))?;
                        continue;
                    }
                    if view.has_inflight() {
                        ring.try_wait(None)
                            .map_err(|cause| Cause::File(cause.into()))?;
                        queued = view.pending();
                        continue 'retire;
                    }
                    queued = view.pending();
                    if queued.is_some() {
                        continue 'retire;
                    }
                    if !tuning.is_quiescent() {
                        return Err(Cause::Tuning);
                    }
                    if let Some(source) = source {
                        let grant = Grant(vacancy, Token::shutdown(), source);
                        admit::Service::arm(auth.issue(grant))
                            .map_err(|cause| Cause::File(poll::Cause::Submit(cause)))?;
                    }
                    return Ok(());
                }
            }
            self.drain::<RESUME, true>()?;
            if view.has_inflight() {
                self.backend
                    .ring
                    .try_wait(None)
                    .map_err(|cause| Cause::File(cause.into()))?;
                queued = view.pending();
                continue;
            }
            queued = view.pending();
            if queued.is_none() {
                break;
            }
        }
        if let Some(out) = self.backend.ring.output() {
            out.flush();
        }
        if STOP || self.backend.tuning.is_quiescent() {
            Ok(())
        } else {
            Err(Cause::Tuning)
        }
    }

    #[cold]
    pub(crate) fn retire(life: &mut Lifecycle<'d, R>, cause: Cause<poll::Cause>) {
        let mut loan = Loan::new(life);
        loan.reap();
        let release = loan.backend.ring.retire();
        loan.reap();
        loan.backend.retired = Some(Failure { cause, release });
    }

    fn reap(&mut self) {
        if let Some(out) = self.backend.ring.output() {
            out.snapshot();
        }
        let mut storage = MaybeUninit::uninit();
        while let Some(packet) = Packet::queued(slot::Vacant::new(&mut storage), self.backend) {
            self.reclaim::<false>(packet);
        }
        if let Some(out) = self.backend.ring.output() {
            out.publish();
        }
    }

    fn reclaim<const RESUME: bool>(&mut self, packet: Removed<'_>) {
        let mut selected = Selection::default();
        let result = match selected.route(packet, self) {
            Ok(action) => self.complete::<RESUME>(action, &mut selected),
            Err(cause) => Err(cause),
        };
        if let Err(cause) = result {
            self.fault(&mut selected, cause);
        }
    }

    fn fault(&mut self, selected: &mut Selection<'d>, cause: Fault) {
        selected.release(self.backend, self.fds.as_ref());
        self.report.report(event::Reclaimed::Fault(cause));
    }

    pub(super) fn drain<const RESUME: bool, const WAIT: bool>(
        &mut self,
    ) -> Result<(), Cause<poll::Cause>> {
        loop {
            self.backend
                .ring
                .acquire()
                .map_err(poll::Cause::from)
                .map_err(Cause::File)?;
            loop {
                loop {
                    let mut storage = MaybeUninit::uninit();
                    let packet = match Packet::next(slot::Vacant::new(&mut storage), self.backend)
                        .map_err(poll::Cause::from)
                        .map_err(Cause::File)?
                    {
                        Some(Some(packet)) => packet,
                        Some(None) => continue,
                        None => break,
                    };
                    self.reclaim::<RESUME>(packet);
                }
                if self
                    .backend
                    .ring
                    .refresh()
                    .map_err(poll::Cause::from)
                    .map_err(Cause::File)?
                    .get()
                    == 0
                {
                    break;
                }
            }
            if !WAIT {
                return Ok(());
            }
            match self
                .backend
                .ring
                .advance()
                .map_err(|cause| Cause::File(cause.into()))?
            {
                enter::Progress::Entered => continue,
                enter::Progress::Idle if !self.flights.is_pending() => return Ok(()),
                enter::Progress::Idle => {}
            }
            self.backend
                .ring
                .try_wait(None)
                .map_err(|cause| Cause::File(cause.into()))?;
        }
    }

    fn advance(
        &mut self,
        parts: &mut Parts,
        tune: <Token as Codec>::Tuning,
        control: Control,
    ) -> Result<Option<Terminal<Complete<'d>>>, Fault> {
        let Some((target, result)) = self
            .backend
            .tuning
            .complete(tune.slot().raw(), &mut parts.raw.outcome)
            .map_err(|cause| parts.reject(fault::Subject::Control(control), cause))?
        else {
            return Ok(None);
        };
        let driver = self.fds.as_ref();
        let receipt = Receipt {
            echo: target,
            _driver: driver.brand,
        };
        let Some(flight) = Complete::bind(self.flights, receipt, driver) else {
            let echo = fault::Echo::new(target);
            return Err(parts.reject(
                fault::Subject::Tuning { echo, control },
                fault::Violation::Stale(echo),
            ));
        };
        Ok(Some((flight, result)))
    }

    fn complete<const RESUME: bool>(
        &mut self,
        action: Action<'_, 'd>,
        selected: &mut Selection<'d>,
    ) -> Result<(), Fault> {
        match action {
            Action::Flight(bound) => reclaim::complete::<RESUME>(self, bound, selected),
            Action::Settled => Ok(()),
            Action::Framework(mut packet, control) => {
                let packet = packet.get_mut();
                match packet.parts.frame(control) {
                    frame::Control::Tuning(tune) => {
                        let control = control.control();
                        let Some((flight, result)) =
                            self.advance(&mut packet.parts, tune, control)?
                        else {
                            return Ok(());
                        };
                        let observed = flight.routing().0;
                        let event = match observed.into() {
                            kind::Shape::Connect(_) => event::Reclaimed::Connect {
                                echo: fault::Echo::new(flight.end(Flow::Last)),
                                result,
                            },
                            kind::Shape::Tuning(_) => event::Reclaimed::Tuning {
                                echo: fault::Echo::new(flight.end(Flow::Last)),
                                result: result.map_err(tuning::errno),
                            },
                            _ => {
                                let echo = fault::Echo::new(flight.end(Flow::Last));
                                return Err(packet.parts.reject(
                                    fault::Subject::Tuning { echo, control },
                                    fault::Violation::Tuning(observed),
                                ));
                            }
                        };
                        self.report.report(event);
                        return Ok(());
                    }
                    frame::Control::Shutdown => {
                        let outcome = packet.parts.raw.outcome;
                        if let Err(cause) = outcome.stopped() {
                            return Err(packet.parts.reject(
                                fault::Subject::Control(control.control()),
                                fault::Violation::Outcome(cause),
                            ));
                        }
                        if self.source.is_some() && outcome.is_error() {
                            return Ok(());
                        }
                        let owned = self.source.take().is_some();
                        if RESUME && owned {
                            *self.pending = Some(Shutdown::Fresh);
                        } else {
                            self.report.report(event::Reclaimed::Shutdown);
                        }
                    }
                    frame::Control::ClosePrep => return packet.parts.close_prep(control),
                    frame::Control::Unknown => return Err(packet.parts.control(control)),
                }
                Ok(())
            }
        }
    }
}
