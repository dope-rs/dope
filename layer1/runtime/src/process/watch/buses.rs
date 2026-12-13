use crate::process::{
    control,
    failure::{
        bus::{Drain, DrainCause, Event, Read, Shutdown, Startup},
        execute,
    },
    watch::{self, Active, Cohort, Message, Poll},
};
use dope_core::{Backend, dope_sys::engine::Inputs, executor::drive::clock};
use o3::{base::time::Positive, mem};
use std::{ops::ControlFlow, time};

pub(in crate::process) fn unexpected<S, F, C: Copy>(
    event: Result<Event, Read>,
    cpu: C,
) -> execute::Cause<S, F, C> {
    match execute::Cause::received(event, cpu) {
        Err(error) => error,
        Ok(event) => execute::Cause::RuntimeEvent { cpu, event },
    }
}

pub(in crate::process) fn ready<S, F, C: Copy>(
    buses: &mut impl Poll<Active<C>>,
    gated: bool,
) -> Result<bool, execute::Cause<S, F, C>> {
    let count = buses.workers();
    let mut installs = count.get();
    let mut ready = if gated { count.get() } else { 0 };
    while installs != 0 || ready != 0 {
        let (cpu, event) = match buses.poll(-1).map_err(execute::Cause::Poll)? {
            None => continue,
            Some(ControlFlow::Break(signal)) => {
                signal.map_err(execute::Cause::TerminationWait)?;
                return Ok(false);
            }
            Some(ControlFlow::Continue(event)) => event,
        };
        match execute::Cause::received(event, cpu)? {
            Event::Installed if installs != 0 => installs -= 1,
            Event::Ready if ready != 0 => ready -= 1,
            event => {
                return Err(execute::Cause::StartupEvent(Startup {
                    cpu,
                    event,
                    workers: count,
                    installed: installs,
                    ready,
                    gated,
                }));
            }
        }
    }
    Ok(true)
}

type Watching<'id, D, N, F> = Result<
    Option<Clock<<N as watch::Notify>::Heartbeat, <D as Cohort<'id>>::Clock>>,
    execute::Cause<<N as watch::Notify>::Error, F, <D as Cohort<'id>>::Cpu>,
>;

pub(in crate::process) fn observe<'id, D: Cohort<'id>, N: watch::Notify, F>(
    group: &mut D,
    live: &mem::raw::Cohort<'id>,
    notify: N,
) -> Watching<'id, D, N, F> {
    let inputs = group.clock();
    let mut buses = group.active(live.members())?;
    if !ready(&mut buses, D::GATED)? {
        return Ok(None);
    }
    let mut clock = Clock::new(notify.ready().map_err(execute::Cause::WatchReady)?, inputs)?;
    loop {
        match buses.poll(clock.timeout()).map_err(execute::Cause::Poll)? {
            None => clock.idle()?,
            Some(ControlFlow::Break(signal)) => {
                signal.map_err(execute::Cause::TerminationWait)?;
                return Ok(Some(clock));
            }
            Some(ControlFlow::Continue((cpu, event))) => return Err(unexpected(event, cpu)),
        }
    }
}

fn event<S, F, C: Copy, H: watch::Heartbeat<S>, I: Inputs>(
    buses: &mut impl Poll<Message<C>>,
    clock: &mut Clock<H, I>,
) -> Result<(C, Event), execute::Cause<S, F, C>> {
    loop {
        if let Some((cpu, event)) = buses.poll(clock.timeout()).map_err(execute::Cause::Poll)? {
            return Ok((cpu, execute::Cause::received(event, cpu)?));
        }
        clock.idle()?;
    }
}

pub(in crate::process) fn drain<S, F, C: Copy, H: watch::Heartbeat<S>, I: Inputs>(
    buses: &mut impl Poll<Message<C>>,
    clock: &mut Clock<H, I>,
    gated: bool,
) -> Result<control::Readiness, execute::Cause<S, F, C>> {
    let count = buses.workers();
    let mut drained = 0;
    let mut done = 0;
    while gated && drained != count.get() {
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

pub(in crate::process) struct Clock<H, I = Backend> {
    inputs: I,
    heartbeat: H,
    period: Positive,
    next: time::Instant,
}

impl<H, I: Inputs> Clock<H, I> {
    fn new<S, F, C>(beat: H, inputs: I) -> Result<Self, execute::Cause<S, F, C>>
    where
        H: watch::Heartbeat<S>,
    {
        let period = beat.period();
        let now = inputs.now();
        let next =
            clock::Range::try_add(now, period.get()).map_err(execute::Cause::HeartbeatDeadline)?;
        Ok(Self {
            inputs,
            heartbeat: beat,
            period,
            next,
        })
    }

    fn timeout(&self) -> i32 {
        let left = self.next.saturating_duration_since(self.inputs.now());
        let whole = left.as_millis();
        let partial = u128::from(!left.subsec_nanos().is_multiple_of(1_000_000));
        (whole + partial).min(i32::MAX as u128) as i32
    }

    fn idle<S, F, C>(&mut self) -> Result<(), execute::Cause<S, F, C>>
    where
        H: watch::Heartbeat<S>,
    {
        let now = self.inputs.now();
        if now < self.next {
            return Ok(());
        }
        let deadline = clock::Range::try_add(now, self.period.get())
            .map_err(execute::Cause::HeartbeatDeadline)?;
        self.heartbeat.pulse().map_err(execute::Cause::WatchPulse)?;
        self.next = deadline;
        Ok(())
    }
}

const _: () = {
    assert!(size_of::<Clock<()>>() == size_of::<time::Duration>() + size_of::<time::Instant>());
};
