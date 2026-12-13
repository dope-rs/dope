use dope_core::driver::route::KeyTag;
use dope_core::driver::settings::Config;

use std::{
    array,
    time::{Duration, Instant},
};

use dope_core::driver::{
    route::indices::SlotIndex,
    schedule,
    schedule::{
        clock,
        clock::timer,
        ready::{Readiness, wake::Address},
    },
};
use dope_core::{
    Backend,
    dope_sys::io::fd::{Fd, NOFILE},
    executor::session::{self, Install},
};
use dope_test::harness::Executor;

use dope_test::setup::{
    profile,
    support::{ROUTE, Targets as _},
};

#[test]
fn preserves_nofile_limit() {
    let before = Backend::try_limit::<NOFILE>().expect("query open-file limit");
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_clean(|_, _: &mut (), _| {
            let after = Backend::try_limit::<NOFILE>().expect("query open-file limit");
            assert_eq!(after.rlim_cur, before.rlim_cur);
            assert_eq!(after.rlim_max, before.rlim_max);
        })
        .expect("driver creation and retirement");
}

#[test]
fn outlives_scope_drop() {
    let config = profile::Datagram::timers::<3>();
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let timer = {
                let mut scope = Install::admit::<(), (), ()>(core, (), ())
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

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, context, turn) = core.split();
            let driver = context.driver_ref();
            let timer = driver.timer();
            let slot = (driver.ready().make_slot(driver.target())).expect("ready slot");
            let now = Instant::now();
            let moment = {
                let sampled = turn.begin_at(clock::Sample::new(now));
                sampled.turn().clock().now()
            };
            let alarms: [_; 2 * schedule::LIMIT] =
                array::from_fn(|_| timer.try_alarm().expect("timer capacity"));
            let [early, late] =
                [1, 2].map(|secs| moment.try_add(Duration::from_secs(secs)).expect("deadline"));
            let address = Address::from(slot.target());
            let (first, second) = alarms.split_at(schedule::LIMIT);
            for (group, due) in [(first, early), (second, late)] {
                for alarm in group {
                    alarm.arm(due, address);
                }
            }
            let after = now + Duration::from_secs(3);
            for (at, spent) in [(now, false), (after, true), (after, true)] {
                let mut active = turn.begin_at(clock::Sample::new(at));
                active.expire();
                assert_eq!(active.is_exhausted(), spent);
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

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let timer = core.driver_ref().timer();
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
        })
        .expect("native retirement");
}

#[test]
fn lease_gates_slot_reuse() {
    let config = profile::Datagram::timers::<1>();

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, context, turn) = core.split();
            let driver = context.driver_ref();
            let timer = driver.timer();
            let [first, second] = [0_u16, 1].map(|slot| {
                let target = driver.tuned_target::<KeyTag<ROUTE>>(SlotIndex::from(slot));
                driver
                    .ready()
                    .make_slot(target.dispatch())
                    .expect("ready slots")
            });
            let address = Address::from(first.target());
            let right = Address::from(second.target());
            let now = Instant::now();
            let moment = {
                let sampled = turn.begin_at(clock::Sample::new(now));
                sampled.turn().clock().now()
            };
            let alarm = timer.try_alarm().expect("timer slot");
            let [early, late] =
                [1, 2].map(|secs| moment.try_add(Duration::from_secs(secs)).expect("deadline"));
            assert!(
                alarm
                    .poll_start(&Duration::from_secs(1), moment, address)
                    .is_pending()
            );
            alarm.arm(late, address);
            assert!(
                alarm
                    .poll_start(&Duration::ZERO, moment, right)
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
            assert!(alarm.arm_and_poll(next, moment, &address).is_pending());
            assert_eq!(timer.earliest(), Some(next));
            alarm.arm_once(early, right);
            drop(active);

            {
                let mut active =
                    turn.begin_at(clock::Sample::new(now + Duration::from_millis(3500)));
                active.expire();
                assert!(!driver.ready().has_ready());
            }

            let now = now + Duration::from_secs(4);
            let mut active = turn.begin_at(clock::Sample::new(now));
            active.expire();
            assert!(matches!(first.take(), Readiness::Idle));
            assert!(matches!(second.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
            assert!(alarm.poll(moment, address).is_ready());
            assert!(alarm.arm_and_poll(early, moment, &address).is_ready());
            assert_eq!(timer.earliest(), None);
            let moment = active.turn().clock().now();
            drop(active);
            drop(alarm);
            drop(second);

            let timer = {
                let idle = timer.try_alarm().expect("idle timer slot");
                assert!(!idle.is_armed());
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                let (timer, state) = idle.into_parts();
                assert!(state.is_none());
                timer
            };

            let timer = {
                let armed = timer.try_alarm().expect("armed timer slot");
                let due = moment
                    .try_add(Duration::from_secs(1))
                    .expect("armed deadline");
                armed.arm_once(due, address);
                assert!(armed.is_armed());
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                assert!(
                    armed
                        .arm_and_poll(moment.into(), moment, &address)
                        .is_ready()
                );
                assert!(!armed.is_armed());
                assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
                armed.arm(due, address);
                assert!(armed.poll_clear().is_pending());
                assert!(!armed.is_armed());
                armed.arm(moment.into(), address);
                assert!(armed.poll_clear().is_ready());
                armed.arm(due, address);
                let (timer, state) = armed.into_parts();
                assert!(matches!(state, Some(at) if at == due));
                assert!(timer.earliest().is_none());
                timer
            };

            let timer = {
                let fired = timer.try_alarm().expect("fired timer slot");
                fired.arm(moment.into(), address);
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

            let reused = timer.try_alarm().expect("released timer slot");
            assert!(!reused.is_armed());
            assert!(matches!(timer.try_alarm(), Err(timer::Exhausted::Slots)));
            let last = moment.clamp_add(Duration::MAX).into_raw();
            let mut sampled = turn.begin_at(clock::Sample::new(last));
            assert!(
                reused
                    .poll_start(
                        &Duration::from_nanos(1),
                        sampled.turn().clock().now(),
                        address,
                    )
                    .is_ready()
            );
            reused.arm(moment.into(), address);
            sampled.expire();
            assert!(reused.poll_clear().is_ready());
            assert!(reused.poll_clear().is_pending());
        })
        .expect("native retirement");
}
