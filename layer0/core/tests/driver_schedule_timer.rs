use dope_core::driver::route::KeyTag;
use dope_core::driver::settings::Config;
use o3::base::num::Epoch;

use crate::common::driver::support::Targets as _;
pub mod common;

use std::{
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use dope_core::driver::{
    route::indices::SlotIndex,
    schedule,
    schedule::{
        clock,
        clock::timer,
        ready::{Readiness, wake::Waker},
    },
};
use dope_core::{
    Backend,
    dope_sys::io::fd::Fd,
    executor::{
        session::{self, Session},
        task::{PollFn, Task, context::Context, time::sleep::Sleep},
    },
};
use dope_test::reclaim::Events;
use dope_test::{fibers::Harness, harness::Executor};

use crate::common::{driver::support::ROUTE, rt::profile};

#[test]
fn preserves_nofile_limit() {
    let before = Backend::try_limit().expect("query open-file limit");
    let mut reports = Events::default();
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_run(&mut reports, |_, _: &mut (), _| {
            let after = Backend::try_limit().expect("query open-file limit");
            assert_eq!(after, before);
        })
        .expect("driver creation and retirement");
}

#[test]
fn outlives_scope_drop() {
    let config = profile::Datagram::timers::<3>();
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let timer = {
                let mut scope = Session::admit::<(), (), ()>(core, (), ())
                    .map_err(|stopped| stopped.finish(session::PROPAGATE))
                    .expect("scope admission");
                scope.driver().driver_ref().timer()
            };
            let alarms = [(); 3].map(|()| timer.try_alarm());
            assert!(alarms.iter().all(Result::is_ok));
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
        })
        .expect("native retirement");
}

#[test]
fn due_work_spends_budget() {
    let config = profile::Datagram::timers::<{ 2 * schedule::LIMIT as u32 }>();

    let mut reports = Events::default();
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, context, turn) = core.split();
            let timer = context.driver_ref().timer();
            let driver = context.driver_ref();
            let slot = (driver.ready().make_slot(driver.target())).expect("ready slot");
            let now = Instant::now();
            let moment = {
                let sampled = turn.begin_at(clock::Sample::new(now));
                sampled.turn().clock().now()
            };
            let alarms = ((0..2 * schedule::LIMIT)
                .map(|_| timer.try_alarm())
                .collect::<Result<Vec<_>, _>>())
            .expect("timer capacity");
            let early = moment.try_add(Duration::from_secs(1));
            assert!(early.is_ok(), "first deadline range");
            let early = early.expect("first deadline");
            let late = moment.try_add(Duration::from_secs(2));
            assert!(late.is_ok(), "second deadline range");
            let late = late.expect("second deadline");
            for (index, alarm) in alarms.iter().enumerate() {
                let due = if index < schedule::LIMIT { early } else { late };
                alarm.arm(due, Waker::from(slot.target()));
            }

            {
                turn.sample(clock::Sample::new(now));
                let mut active = turn.begin();
                active.expire();
                assert!(!active.is_exhausted());
            }

            {
                turn.sample(clock::Sample::new(now + Duration::from_secs(3)));
                let mut active = turn.begin();
                active.expire();
                assert!(active.is_exhausted());
            }

            {
                turn.sample(clock::Sample::new(now + Duration::from_secs(3)));
                let mut active = turn.begin();
                active.expire();
                assert!(active.is_exhausted());
            }
            let mut active = turn.begin();
            active.expire();
            assert!(!active.is_exhausted());
        })
        .expect("native retirement");
}

#[test]
fn zero_capacity_rejects() {
    let config = profile::Datagram::timers::<0>();

    let mut reports = Events::default();
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let timer = core.driver_ref().timer();
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
        })
        .expect("native retirement");
}

#[test]
fn lease_gates_slot_reuse() {
    let config = profile::Datagram::timers::<1>();

    let mut reports = Events::default();
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, context, turn) = core.split();
            let timer = context.driver_ref().timer();
            let driver = context.driver_ref();
            let ready = (driver.ready().make_slot(driver.target())).expect("ready slot");
            let now = Instant::now();
            let moment = {
                let sampled = turn.begin_at(clock::Sample::new(now));
                sampled.turn().clock().now()
            };

            let timer = {
                let idle = (timer.try_alarm()).expect("idle timer slot");
                assert!(!idle.is_armed());
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                let (timer, state) = idle.into_parts();
                assert!(state.is_none());
                timer
            };

            let timer = {
                let armed = (timer.try_alarm()).expect("armed timer slot");
                let due = moment.try_add(Duration::from_secs(1));
                assert!(due.is_ok(), "armed deadline range");
                let due = due.expect("armed deadline");
                armed.arm_once(due, Waker::from(ready.target()));
                assert!(armed.is_armed());
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                assert!(
                    armed
                        .arm_and_poll(moment.into(), moment, Waker::from(ready.target()))
                        .is_ready()
                );
                assert!(!armed.is_armed());
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                armed.arm(due, Waker::from(ready.target()));
                let (timer, state) = armed.into_parts();
                assert!(matches!(state, Some(at) if at == due));
                assert!(timer.earliest().is_none());
                timer
            };

            let timer = {
                let fired = (timer.try_alarm()).expect("fired timer slot");
                fired.arm(moment.into(), Waker::from(ready.target()));
                {
                    turn.sample(clock::Sample::new(now));
                    let mut active = turn.begin();
                    active.expire();
                    assert!(!active.is_exhausted());
                }
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                assert!(fired.is_armed());
                let (timer, state) = fired.into_parts();
                assert!(state.is_none());
                timer
            };

            let reused = (timer.try_alarm()).expect("released timer slot");
            assert!(!reused.is_armed());
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
            let last = moment.clamp_add(Duration::MAX).into_raw();
            let sampled = turn.begin_at(clock::Sample::new(last));
            assert!(
                reused
                    .poll_start(
                        &Duration::from_nanos(1),
                        sampled.turn().clock().now(),
                        Waker::from(ready.target()),
                    )
                    .is_ready()
            );
        })
        .expect("native retirement");
}

#[test]
fn rearm_replaces_delivery() {
    let config = profile::Datagram::timers::<1>();

    let mut reports = Events::default();
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, context, turn) = core.split();
            let timer = context.driver_ref().timer();
            let driver = context.driver_ref();
            let expected = [0_u16, 1].map(|slot| {
                driver
                    .targets::<KeyTag<ROUTE>>()
                    .bind(SlotIndex::from(slot), Epoch::INITIAL)
                    .dispatch()
            });
            let [first, second] =
                expected.map(|target| driver.ready().make_slot(target).expect("ready slots"));
            let now = Instant::now();
            let moment = {
                let sampled = turn.begin_at(clock::Sample::new(now));
                sampled.turn().clock().now()
            };
            let alarm = (timer.try_alarm()).expect("timer slot");
            let early = moment.try_add(Duration::from_secs(1));
            assert!(early.is_ok(), "first deadline range");
            let early = early.expect("first deadline");
            let late = moment.try_add(Duration::from_secs(2));
            assert!(late.is_ok(), "second deadline range");
            let late = late.expect("second deadline");
            assert!(
                alarm
                    .poll_start(&early, moment, Waker::from(first.target()))
                    .is_pending()
            );
            alarm.arm(late, Waker::from(first.target()));
            assert!(
                alarm
                    .poll_start(&Duration::ZERO, moment, Waker::from(second.target()))
                    .is_pending()
            );

            {
                let mut active =
                    turn.begin_at(clock::Sample::new(now + Duration::from_millis(1500)));
                active.expire();
                assert!(!driver.ready().has_ready());
            }

            let mut active = turn.begin_at(clock::Sample::new(now + Duration::from_secs(3)));
            let moment = active.turn().clock().now();
            active.expire();
            assert!(matches!(first.take(), Readiness::Idle));
            assert!(matches!(second.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
            let next = moment
                .try_add(Duration::from_secs(1))
                .expect("rearmed deadline");
            assert!(
                alarm
                    .arm_and_poll(next, moment, Waker::from(first.target()))
                    .is_pending()
            );
            assert_eq!(timer.earliest(), Some(next));
            alarm.arm_once(early, Waker::from(second.target()));
            drop(active);

            {
                let mut active =
                    turn.begin_at(clock::Sample::new(now + Duration::from_millis(3500)));
                active.expire();
                assert!(!driver.ready().has_ready());
            }

            let mut active = turn.begin_at(clock::Sample::new(now + Duration::from_secs(4)));
            active.expire();
            assert!(matches!(first.take(), Readiness::Idle));
            assert!(matches!(second.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
            assert!(
                alarm
                    .poll_start(&next, moment, Waker::from(first.target()))
                    .is_ready()
            );
            assert!(
                alarm
                    .poll_start(&early, moment, Waker::from(first.target()))
                    .is_ready()
            );
            assert_eq!(timer.earliest(), None);
        })
        .expect("native retirement");
}

#[test]
fn sleep_admission() {
    Executor((), profile::Datagram::timers::<1>())
        .try_clean(|scope, _: &mut (), _| {
            let (_, context, control) = scope.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let root = Harness::try_root(core).expect("ready slot");
            let sleep = Sleep::new(core.timer(), Duration::ZERO).expect("timer slot");
            let mut fiber = pin!(Task::new(sleep));
            {
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                let mut context = Context::new(root.target(), work, driver);
                assert_eq!(context.poll(fiber.as_mut()), Poll::Ready(()));
                assert_eq!(context.poll(fiber.as_mut()), Poll::Pending);
            }
        })
        .expect("native lifecycle");
}

#[test]
fn until_preserves_origin() {
    Executor((), profile::Datagram::timers::<2>())
        .try_clean(|scope, _: &mut (), _| {
            let (_, driver, schedule) = scope.split();
            let driver = driver.context();
            let core = driver.driver_ref();
            let start = core
                .clock()
                .now()
                .try_add(Duration::from_secs(86_400))
                .expect("manual origin");
            let deadline = start.try_add(Duration::from_millis(19)).expect("deadline");
            let root = Harness::try_root(core).expect("ready slot");
            let mut until = Sleep::until(core.timer(), deadline).expect("absolute timer");
            let mut relative =
                Sleep::new(core.timer(), Duration::from_millis(10)).expect("relative timer");
            for (millis, expected) in [
                (0, (Poll::Pending, Poll::Pending)),
                (10, (Poll::Pending, Poll::Ready(()))),
                (19, (Poll::Ready(()), Poll::Pending)),
            ] {
                let now = start
                    .try_add(Duration::from_millis(millis))
                    .expect("turn time");
                let turn = schedule.begin_at(clock::Sample::new(now.into_raw()));
                let mut fiber = pin!(Task::new(PollFn::new(|context| {
                    Poll::Ready((
                        until.poll_sleep(&mut *context),
                        relative.poll_sleep(context),
                    ))
                })));
                {
                    let work = turn.turn().app();
                    let _share = work.share::<{ schedule::LIMIT }>();
                    let mut context = Context::new(root.target(), work, &mut *driver);
                    assert_eq!(context.poll(fiber.as_mut()), Poll::Ready(expected));
                }
            }
        })
        .expect("native lifecycle");
}
