use crate::{
    Fault, Reported, Token,
    driver::{
        life::{Failure, Lifecycle, Shutdown},
        result::poll,
        retained::flight::{self, Complete, GENERATION_BITS, INDEX_BITS, Target},
    },
    io::event::Kind,
    ring::{Frame, Grant, retire, tuning},
};

pub(crate) mod dispatch;
pub(crate) mod host;
mod owned;
pub(crate) mod packet;
use packet::{
    Packet,
    actions::{Action, Notice},
};

use dope_sys::{
    engine::{Port, Publish as _, admit, shutdown::Cause},
    io::reactor::{
        complete::flags::Flow,
        event::{self, fault, kind},
    },
    ring::enter,
    table::token::frame,
};
use o3::{depot::arena::flight::Wire, mem::slot};

pub(crate) struct Receipt<'d> {
    echo: flight::Echo,
    _driver: crate::driver::Invariant<'d>,
}

impl From<Receipt<'_>> for Wire<Target, INDEX_BITS, GENERATION_BITS> {
    fn from(receipt: Receipt<'_>) -> Self {
        receipt.echo.into()
    }
}

pub(super) fn finish<const STOP: bool, const RESUME: bool>(
    life: &mut Lifecycle<'_, impl event::Report<Event = Reported>>,
) -> Result<(), Cause<poll::Cause>> {
    let view = life.local.driver.descriptors().retirement();
    let mut queued = view.pending();
    'retire: loop {
        retire::drain(life.local.backend, view, queued, life.report)
            .map_err(poll::Cause::from)
            .map_err(Cause::File)?;
        life.local
            .backend
            .ring
            .submit()
            .map_err(|cause| Cause::File(cause.into()))?;
        if RESUME && !STOP {
            loop {
                drain::<RESUME, false>(life)?;
                let source = life.source;
                let (ring, tuning, auth) = life.local.backend.split();
                let Some(vacancy) = ring.try_idle().map_err(|cause| Cause::File(cause.into()))?
                else {
                    continue;
                };
                if life.local.flights.is_pending() {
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
        drain::<RESUME, true>(life)?;
        if view.has_inflight() {
            life.local
                .backend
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
    if let Some(out) = life.local.backend.ring.output() {
        out.flush();
    }
    if STOP || life.local.backend.tuning.is_quiescent() {
        Ok(())
    } else {
        Err(Cause::Tuning)
    }
}

#[cold]
pub(crate) fn fail(
    life: &mut Lifecycle<'_, impl event::Report<Event = Reported>>,
    cause: Cause<poll::Cause>,
) {
    reap(life);
    let release = life.local.backend.ring.retire();
    reap(life);
    life.local.backend.retired = Some(Failure { cause, release });
}

fn reap(life: &mut Lifecycle<'_, impl event::Report<Event = Reported>>) {
    if let Some(out) = life.local.backend.ring.output() {
        out.snapshot();
    }
    while !matches!(
        Packet::queued::<false>(life, None),
        Action::Control(Notice::Empty)
    ) {}
    if let Some(out) = life.local.backend.ring.output() {
        out.publish();
    }
}

pub(super) fn drain<const RESUME: bool, const WAIT: bool>(
    life: &mut Lifecycle<'_, impl event::Report<Event = Reported>>,
) -> Result<(), Cause<poll::Cause>> {
    loop {
        life.local
            .backend
            .ring
            .acquire()
            .map_err(poll::Cause::from)
            .map_err(Cause::File)?;
        loop {
            if let Action::Control(Notice::Empty) = Packet::poll::<RESUME>(life, None)
                .map_err(poll::Cause::from)
                .map_err(Cause::File)?
            {
                let count = life
                    .local
                    .backend
                    .ring
                    .refresh()
                    .map_err(poll::Cause::from)
                    .map_err(Cause::File)?;
                if count.get() == 0 {
                    break;
                }
            }
        }
        if !WAIT {
            return Ok(());
        }
        match life
            .local
            .backend
            .ring
            .advance()
            .map_err(|cause| Cause::File(cause.into()))?
        {
            enter::Progress::Entered => continue,
            enter::Progress::Idle if !life.local.flights.is_pending() => return Ok(()),
            enter::Progress::Idle => {}
        }
        life.local
            .backend
            .ring
            .try_wait(None)
            .map_err(|cause| Cause::File(cause.into()))?;
    }
}

fn bind<'d>(local: &crate::driver::Local<'d>, echo: flight::Echo) -> Option<Complete<'d>> {
    let driver = &local.driver;
    let receipt = Receipt {
        echo,
        _driver: driver.brand,
    };
    Complete::bind(&local.flights, receipt, driver)
}

fn frame<'event, 'd, const RESUME: bool>(
    life: &mut Lifecycle<'d, impl event::Report<Event = Reported>>,
    packet: &mut Packet,
    control: Frame,
    output: Option<slot::Vacant<'event, Kind<'d>>>,
) -> Result<Action<'event, 'd>, Fault> {
    match packet.parts.frame(control) {
        frame::Control::Tuning(tune) => {
            let control = control.control();
            let parts = &mut packet.parts;
            let (target, result) = match life
                .local
                .backend
                .tuning
                .complete(tune.slot().raw(), &mut parts.raw.outcome)
            {
                Ok(Some(pair)) => pair,
                Ok(None) => return Ok(Action::Control(Notice::Settled)),
                Err(cause) => return Err(parts.reject(fault::Subject::Control(control), cause)),
            };
            let Some(flight) = bind(&life.local, target) else {
                let echo = fault::Echo::new(target);
                return Err(parts.reject(
                    fault::Subject::Tuning { echo, control },
                    fault::Violation::Stale(echo),
                ));
            };
            if let Some(output) = output {
                return packet
                    .tuning((flight, result), control, output)
                    .map(Action::Emit);
            }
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
            life.report.report(event);
        }
        frame::Control::Shutdown => {
            let outcome = packet.parts.raw.outcome;
            let result = if output.is_some() {
                outcome.shutdown()
            } else {
                outcome.stopped()
            };
            if let Err(cause) = result {
                return Err(packet.parts.reject(
                    fault::Subject::Control(control.control()),
                    fault::Violation::Outcome(cause),
                ));
            }
            if output.is_some() {
                life.source = None;
                return Ok(Action::Control(Notice::Shutdown));
            }
            if life.source.is_some() && outcome.is_error() {
                return Ok(Action::Control(Notice::Settled));
            }
            let owned = life.source.take().is_some();
            if RESUME && owned {
                life.pending = Some(Shutdown::Fresh);
            } else {
                life.report.report(event::Reclaimed::Shutdown);
            }
        }
        frame::Control::ClosePrep => packet.parts.close_prep(control)?,
        frame::Control::Unknown => return Err(packet.parts.control(control)),
    }
    Ok(Action::Control(Notice::Settled))
}
