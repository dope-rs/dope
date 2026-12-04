use dope_core::driver::route::KeyTag;
use dope_core::driver::settings::Config;
use o3::base::num::Epoch;

use crate::common::driver::support::Targets as _;
pub mod common;

use std::time::{Duration, Instant};

use dope_core::driver::{
    route::indices::SlotIndex,
    schedule,
    schedule::{
        clock,
        clock::timer,
        ready::{Readiness, wake::Waker},
    },
    settings,
    settings::Schedule,
};
use dope_core::{
    Backend,
    dope_sys::io::fd::Fd,
    executor::{
        Build as _,
        session::{self, Session},
    },
};
use dope_test::reclaim::Events;
use settings::demands::slots::Slots;

use crate::common::{driver::support::ROUTE, rt::profile};

#[test]
fn preserves_nofile_limit() {
    let before = Backend::try_limit().expect("query open-file limit");
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE),
        (),
        (),
        &mut reports,
        |_, _, _| {
            let after = Backend::try_limit().expect("query open-file limit");
            assert_eq!(after, before);
        },
        |native| native.expect("driver creation and retirement"),
    );
}

#[test]
fn outlives_scope_drop() {
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE);
    let config = config.set_schedule(settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        config.schedule().ready(),
        Slots::fixed::<3>(),
    )));
    let mut reports = Events::default();
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let timer = {
                let mut scope = Session::admit::<(), (), ()>(core, (), None)
                    .map_err(session::Completed::finish)
                    .expect("scope admission");
                scope.driver().driver_ref().timer()
            };
            let alarms = [(); 3].map(|()| timer.try_alarm());
            assert!(alarms.iter().all(Result::is_ok));
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
        },
        |native| native.expect("native retirement"),
    );
    let reports = reports.0;
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn due_work_spends_budget() {
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE);
    let config = config.set_schedule(settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        config.schedule().ready(),
        Slots::fixed::<{ 2 * schedule::LIMIT as u32 }>(),
    )));

    let mut reports = Events::default();
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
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
        },
        |native| native.expect("native retirement"),
    );
}

#[test]
fn zero_capacity_rejects() {
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE);
    let config = config.set_schedule(settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        config.schedule().ready(),
        Slots::fixed::<0>(),
    )));

    let mut reports = Events::default();
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let timer = core.driver_ref().timer();
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
        },
        |native| native.expect("native retirement"),
    );
}

#[test]
fn lease_gates_slot_reuse() {
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE);
    let config = config.set_schedule(settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        config.schedule().ready(),
        Slots::fixed::<1>(),
    )));

    let mut reports = Events::default();
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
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
                armed.arm(due, Waker::from(ready.target()));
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
        },
        |native| native.expect("native retirement"),
    );
}

#[test]
fn rearm_replaces_delivery() {
    let config =
        Config::for_profile::<profile::Datagram<2, 8>>().with_domains(settings::Domain::ONE);
    let config = config.set_schedule(settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        config.schedule().ready(),
        Slots::fixed::<1>(),
    )));

    let mut reports = Events::default();
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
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
                    .poll_until(&early, moment, Waker::from(first.target()))
                    .is_pending()
            );
            alarm.arm(late, Waker::from(first.target()));
            assert!(
                alarm
                    .poll_after(&Duration::ZERO, moment, Waker::from(second.target()))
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
            drop(active);

            {
                let mut active =
                    turn.begin_at(clock::Sample::new(now + Duration::from_millis(3500)));
                active.expire();
                assert!(!driver.ready().has_ready());
            }

            let mut active = turn.begin_at(clock::Sample::new(now + Duration::from_secs(4)));
            active.expire();
            assert!(matches!(first.take(), Readiness::Ready));
            assert!(matches!(second.take(), Readiness::Idle));
            assert!(!driver.ready().has_ready());
            assert!(
                alarm
                    .poll_until(&next, moment, Waker::from(first.target()))
                    .is_ready()
            );
            assert!(
                alarm
                    .poll_until(&early, moment, Waker::from(first.target()))
                    .is_ready()
            );
            assert_eq!(timer.earliest(), None);
        },
        |native| native.expect("native retirement"),
    );
}
