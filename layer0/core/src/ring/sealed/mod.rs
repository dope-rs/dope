use crate::{
    Fault, Reported, Token,
    driver::{
        life::{Lifecycle, Shutdown},
        result::poll,
        retained::flight::{self, Complete, GENERATION_BITS, INDEX_BITS, Target},
    },
    io::fd::access::Access,
    ring::{Engine, Grant, retire},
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
        Codec as _,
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

pub(super) struct Loan<'a, 'd, R> {
    pub(super) backend: &'a mut Engine,
    flights: &'a flight::Installed<'d>,
    pub(super) fds: Access<'d>,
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
    ) -> Result<(), Cause<Fault, poll::Cause>> {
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

    pub(super) fn failed<const RESUME: bool>(
        &mut self,
        cause: poll::Cause,
    ) -> Cause<Fault, poll::Cause> {
        if let Some(out) = self.backend.ring.output() {
            out.snapshot();
        }
        let mut first = None;
        let mut storage = MaybeUninit::uninit();
        while let Some(packet) = Packet::queued(slot::Vacant::new(&mut storage), self.backend) {
            self.reclaim::<RESUME>(packet, &mut first);
        }
        if let Some(out) = self.backend.ring.output() {
            out.publish();
            out.flush();
        }
        match first {
            Some(_) => Cause::Reactor {
                cause,
                completion: first,
            },
            None => Cause::File(cause),
        }
    }

    fn reclaim<const RESUME: bool>(&mut self, packet: Removed<'_>, first: &mut Option<Fault>) {
        let mut selected = Selection::default();
        let result = match selected.route(packet, self) {
            Ok(action) => self.complete::<RESUME>(action, &mut selected),
            Err(cause) => Err(cause),
        };
        if let Err(cause) = result {
            selected.release(self.backend, self.fds.as_ref());
            first.get_or_insert(cause);
            self.report.report(event::Reclaimed::Fault(cause));
        }
    }

    pub(super) fn drain<const RESUME: bool, const WAIT: bool>(
        &mut self,
    ) -> Result<(), Cause<Fault, poll::Cause>> {
        loop {
            self.backend
                .ring
                .acquire()
                .map_err(poll::Cause::from)
                .map_err(Cause::File)?;
            loop {
                let mut first = None;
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
                    self.reclaim::<RESUME>(packet, &mut first);
                }
                if let Some(cause) = first {
                    if let Some(out) = self.backend.ring.output() {
                        out.publish();
                    }
                    return Err(Cause::Completion(cause));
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

    fn complete<const RESUME: bool>(
        &mut self,
        action: Action<'_, 'd>,
        selected: &mut Selection<'d>,
    ) -> Result<(), Fault> {
        match action {
            Action::Flight(bound, _) => reclaim::complete::<RESUME>(self, bound, selected),
            Action::Settled => Ok(()),
            Action::Framework(mut packet, control) => {
                let packet = packet.get_mut();
                match packet.parts.frame(control) {
                    frame::Control::Tuning(tune) => {
                        let control = control.control();
                        let Some(state) =
                            packet
                                .parts
                                .advance(&mut self.backend.tuning, tune, control)?
                        else {
                            return Ok(());
                        };
                        let result = packet.parts.tuning_value(&state, control)?;
                        let target = state.target();
                        let driver = self.fds.as_ref();
                        let receipt = Receipt {
                            echo: target,
                            _driver: driver.brand,
                        };
                        let Some(flight) = Complete::bind(self.flights, receipt, driver) else {
                            state.clear();
                            let echo = fault::Echo::new(target);
                            return Err(packet.parts.reject(
                                fault::Subject::Tuning { echo, control },
                                fault::Violation::Stale(echo),
                            ));
                        };
                        let observed = flight.routing().0;
                        let event = match observed.into() {
                            kind::Shape::Connect(_) => {
                                let result = packet::connected(state, result);
                                event::Reclaimed::Connect {
                                    echo: fault::Echo::new(flight.end(Flow::Last)),
                                    result,
                                }
                            }
                            kind::Shape::Tuning(_) => {
                                state.clear();
                                event::Reclaimed::Tuning {
                                    echo: fault::Echo::new(flight.end(Flow::Last)),
                                    result: result.and(Ok(())),
                                }
                            }
                            _ => {
                                state.clear();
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
                    frame::Control::ClosePrep => packet.parts.close_prep(control, self.report),
                    frame::Control::Unknown => return Err(packet.parts.control(control)),
                }
                Ok(())
            }
        }
    }
}
