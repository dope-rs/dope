use dope_test::harness::{Executor, scenario::TIMEOUT};
use engine::core::{
    driver::{route, route::indices::SlotIndex, settings::errors::Claim},
    executor::{
        InstallError,
        session::{self, PROPAGATE},
    },
    o3::base::num::Epoch,
};
use fibers::{fiber_fn, session::Drive as _, task::Ready};
use std::{
    cell::Cell,
    marker::{PhantomData, PhantomPinned},
};

pub mod common;

use common::{
    fibers::Scoped,
    macros::{fairness::tree::Branch, *},
    native,
};

#[fiber_fn('d, fibers)]
async fn sum_repeated<'d>() -> usize {
    let mut sum = 0usize;
    for value in 1usize..=4 {
        sum += Ready::new(value).await;
    }
    sum
}

#[test]
fn lifecycle_counts() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, _: &mut (), _| {
        for drive in [true, false] {
            let calls: [Counts; 3] = Default::default();
            let app = Dispatcher::new(calls.each_ref());
            PROPAGATE
                .run(session, app, TIMEOUT, |app| {
                    if drive {
                        app.drive((), Ready::new(())).expect("dispatcher stalled");
                        assert!(calls.iter().all(|c| c.tick.get() >= 1));
                        assert_eq!(app.drive((), sum_repeated()).expect("sum stalled"), 10);
                        let value = String::from("application-scope");
                        let scoped = Scoped {
                            value: &value,
                            driver: PhantomData,
                        };
                        assert_eq!(app.drive((), scoped.ready()).expect("scope stalled"), value);
                    }
                })
                .expect("dispatcher teardown");
            if !drive {
                assert_eq!(calls.each_ref().map(Counts::lifecycle), [[1; 3]; 3]);
            }
        }
        let calls = Counts::default();
        let app = Forward {
            inner: Forward {
                inner: Field::<_, 6>(&calls, PhantomPinned),
            },
        };
        PROPAGATE
            .run(session, app, TIMEOUT, |_| {})
            .expect("forward teardown");
        assert_eq!(calls.lifecycle(), [1; 3]);
    })
}

#[test]
fn shared_budgets() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, _: &mut (), _| {
        let first = [const { Cell::new(None) }; 3];
        let app = Dispatcher::new(first.each_ref());
        PROPAGATE
            .run(session, app, TIMEOUT, |app| {
                app.drive((), Ready::new(()))
                    .expect("priority fiber stalled");
            })
            .expect("application teardown");
        assert_eq!(
            first.map(Cell::into_inner),
            [Some((254, 253)), Some((1, 1)), Some((1, 1))]
        );
    })
}

#[test]
fn routes_active_owners() {
    let result =
        Executor((), native::CONFIG).try_run(&mut native::Report, |session, _: &mut (), _| {
            let driver = session.driver().driver_ref();
            let target = driver
                .targets::<route::KeyTag<3>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let absent = driver.ready().make_slot(target).expect("optional slot");
            let target = driver
                .targets::<route::KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = driver.ready().make_slot(target).expect("nested slot");
            let calls: [Counts; 3] = Default::default();
            absent.activate();
            ready.activate();
            PROPAGATE
                .run(
                    session,
                    Branch {
                        first: Optional::<&Counts> { optional: None },
                        second: Dispatcher::new(calls.each_ref()),
                    },
                    TIMEOUT,
                    |app| app.drive((), Ready::new(())).expect("wake turn"),
                )
                .expect("application teardown");
            assert_eq!(calls.map(|count| count.activate.get()), [1, 1, 0]);

            let repeated = Counts::default();
            let calls: [Counts; 3] = Default::default();
            let rejected: Result<(), session::Error<()>> = PROPAGATE.run(
                session,
                Branch {
                    first: Optional {
                        optional: Some(Field(&repeated, PhantomPinned)),
                    },
                    second: Dispatcher::new(calls.each_ref()),
                },
                TIMEOUT,
                |_app| {},
            );
            assert!(matches!(
                rejected,
                Err(session::Error::Install {
                    cause: InstallError::Claim(
                        Claim::DuplicateRoute(id)
                    ),
                    disarm: None,
                }) if id == route::Id::fixed::<3>()
            ));
            assert_eq!(repeated.lifecycle(), [1; 3]);
            assert_eq!(repeated.tick.get(), 0);
        });
    assert!(result.is_ok(), "{result:?}");
}
