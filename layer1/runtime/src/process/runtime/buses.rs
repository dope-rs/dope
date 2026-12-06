use crate::process::{
    control,
    failure::{
        bus::{Drain, DrainCause, Event, Read, Shutdown, Startup},
        execute,
    },
    runtime::{sealed::Buses, task::Entry},
    watch,
};
use dope_core::{
    Backend, dope_sys::thread::signal, executor::drive::clock, platform::affinity::Cpu,
};
use o3::base::time::Positive;
use std::{mem, ops::ControlFlow, time};

pub(super) fn unexpected<S, F>(event: Result<Event, Read>, cpu: Cpu) -> execute::Cause<S, F> {
    match execute::Cause::received(event, cpu) {
        Err(error) => error,
        Ok(event) => execute::Cause::RuntimeEvent { cpu, event },
    }
}

pub(super) fn ready<I, E: Entry<I, X>, X, S, F>(
    buses: &mut Buses<'_, I, E, X, 1>,
    source: &signal::Source<'_, Backend>,
) -> Result<bool, execute::Cause<S, F>> {
    let count = buses.workers();
    let mut installs = count.get();
    let mut ready = if E::GATED { count.get() } else { 0 };
    while installs != 0 || ready != 0 {
        let (cpu, event) = match buses.poll(-1).map_err(execute::Cause::Poll)? {
            None => continue,
            Some(ControlFlow::Break(())) => {
                source.wait().map_err(execute::Cause::TerminationWait)?;
                return Ok(false);
            }
            Some(ControlFlow::Continue(event)) => event,
        };
        match execute::Cause::<S, F>::received(event, cpu)? {
            Event::Installed if installs != 0 => installs -= 1,
            Event::Ready if ready != 0 => ready -= 1,
            event => {
                return Err(execute::Cause::StartupEvent(Startup {
                    cpu,
                    event,
                    workers: count,
                    installed: installs,
                    ready,
                    gated: E::GATED,
                }));
            }
        }
    }
    Ok(true)
}

pub(super) fn watch<I, E: Entry<I, X>, X, S, F, H: watch::Heartbeat<S>>(
    active: Buses<'_, I, E, X, 1>,
    source: &signal::Source<'_, Backend>,
    notify: impl watch::Notify<Error = S, Heartbeat = H>,
) -> Result<Option<Clock<H>>, execute::Cause<S, F>> {
    let mut clock;
    {
        let mut buses = active;
        if !ready(&mut buses, source)? {
            return Ok(None);
        }
        clock = Clock::new(notify.ready().map_err(execute::Cause::WatchReady)?)?;
        loop {
            match buses.poll(clock.timeout()).map_err(execute::Cause::Poll)? {
                None => clock.idle()?,
                Some(ControlFlow::Break(())) => {
                    source.wait().map_err(execute::Cause::TerminationWait)?;
                    break;
                }
                Some(ControlFlow::Continue((cpu, event))) => {
                    return Err(unexpected(event, cpu));
                }
            }
        }
    }
    Ok(Some(clock))
}

fn event<I, E, X, S, F, H: watch::Heartbeat<S>>(
    buses: &mut Buses<'_, I, E, X, 0>,
    clock: &mut Clock<H>,
) -> Result<(Cpu, Event), execute::Cause<S, F>> {
    loop {
        if let Some((cpu, event)) = buses.poll(clock.timeout()).map_err(execute::Cause::Poll)? {
            return Ok((cpu, execute::Cause::received(event, cpu)?));
        }
        clock.idle()?;
    }
}

pub(super) fn drain<I, E: Entry<I, X>, X, S, F, H: watch::Heartbeat<S>>(
    buses: &mut Buses<'_, I, E, X, 0>,
    clock: &mut Clock<H>,
) -> Result<control::Readiness, execute::Cause<S, F>> {
    let count = buses.workers();
    let mut drained = 0;
    let mut done = 0;
    while E::GATED && drained != count.get() {
        let (cpu, event) = event(buses, clock)?;
        match event {
            Event::Drain => drained += 1,
            Event::Done => done += 1,
            event => {
                return Err(execute::Cause::Drain(Drain {
                    cause: DrainCause::Event { cpu, event },
                    workers: count,
                    drained,
                    done,
                }));
            }
        }
        if done == count.get() && drained != count.get() {
            return Err(execute::Cause::Drain(Drain {
                cause: DrainCause::Order,
                workers: count,
                drained,
                done,
            }));
        }
    }
    clock
        .heartbeat
        .draining()
        .map_err(execute::Cause::WatchDrain)?;
    while done != count.get() {
        let (cpu, event) = event(buses, clock)?;
        match event {
            Event::Done => done += 1,
            event => {
                return Err(execute::Cause::ShutdownEvent(Shutdown {
                    cpu,
                    event,
                    workers: count,
                    done,
                }));
            }
        }
    }
    Ok(control::Readiness::Required)
}

pub(super) struct Clock<H> {
    heartbeat: H,
    period: Positive,
    next: time::Instant,
}

impl<H> Clock<H> {
    fn new<S, F>(beat: H) -> Result<Self, execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        let period = beat.period();
        let now = time::Instant::now();
        let next =
            clock::Range::try_add(now, period.get()).map_err(execute::Cause::HeartbeatDeadline)?;
        Ok(Self {
            heartbeat: beat,
            period,
            next,
        })
    }

    fn timeout(&self) -> i32 {
        let left = self.next.saturating_duration_since(time::Instant::now());
        let whole = left.as_millis();
        let partial = u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
        (whole + partial).min(i32::MAX as u128) as i32
    }

    fn idle<S, F>(&mut self) -> Result<(), execute::Cause<S, F>>
    where
        H: watch::Heartbeat<S>,
    {
        if time::Instant::now() < self.next {
            return Ok(());
        }
        let deadline = clock::Range::try_add(time::Instant::now(), self.period.get())
            .map_err(execute::Cause::HeartbeatDeadline)?;
        self.heartbeat.pulse().map_err(execute::Cause::WatchPulse)?;
        self.next = deadline;
        Ok(())
    }
}

const _: () = {
    assert!(
        mem::size_of::<Clock<()>>()
            == mem::size_of::<time::Duration>() + mem::size_of::<time::Instant>()
    );
};
