use dope_test::harness::scenario::TIMEOUT;
use engine::core::executor::{Build as _, InstallError, session::PROPAGATE};
use engine::core::o3::base::num::Epoch;

use crate::common::native;
pub mod common;

use std::{
    cell::Cell,
    marker::{PhantomData, PhantomPinned},
    rc::Rc,
};

use counter::Counter;
use engine::core::executor::task::Ready;
use engine::{
    core::driver::{route, route::indices::SlotIndex, settings::errors::Claim},
    core::executor::session,
};

use crate::common::macros::{fairness::tree::Branch, *};

#[test]
fn block_ticks_every_field() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, sess| {
            let app = Dispatcher::default();
            let ticks = [
                Rc::clone(&app.a.calls.tick),
                Rc::clone(&app.b.calls.tick),
                Rc::clone(&app.c.calls.tick),
            ];
            let result = PROPAGATE.run(sess, app, TIMEOUT, |app| {
                app.drive((), Ready::new(()))
                    .expect("dispatcher fiber stalled");
            });
            assert!(result.is_ok(), "application teardown");
            assert!(ticks.into_iter().all(|ticks| ticks.get() >= 1));
        },
        |result| {
            assert!(result.is_ok(), "{result:?}");
        },
    );
}

#[test]
fn lifecycle_counts() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, session| {
            let app = Dispatcher::default();
            let shutdown = [
                Rc::clone(&app.a.calls.shutdown),
                Rc::clone(&app.b.calls.shutdown),
                Rc::clone(&app.c.calls.shutdown),
            ];
            let install = [
                Rc::clone(&app.a.calls.install),
                Rc::clone(&app.b.calls.install),
                Rc::clone(&app.c.calls.install),
            ];
            let finish = [
                Rc::clone(&app.a.calls.finish),
                Rc::clone(&app.b.calls.finish),
                Rc::clone(&app.c.calls.finish),
            ];
            let result = PROPAGATE.run(session, app, TIMEOUT, |_app| {});
            assert!(result.is_ok(), "dispatcher teardown");
            assert!(install.into_iter().all(|calls| calls.get() == 1));
            assert!(shutdown.into_iter().all(|calls| calls.get() == 1));
            assert!(finish.into_iter().all(|calls| calls.get() == 1));

            let forward = Counter::default();
            let install = Rc::clone(&forward.calls.install);
            let shutdown = Rc::clone(&forward.calls.shutdown);
            let finish = Rc::clone(&forward.calls.finish);
            let result = PROPAGATE.run(
                session,
                Nested {
                    inner: Forward { inner: forward },
                },
                TIMEOUT,
                |_app| {},
            );
            assert!(result.is_ok(), "forward teardown");
            assert_eq!(install.get(), 1);
            assert_eq!(shutdown.get(), 1);
            assert_eq!(finish.get(), 1);
        },
        |result| {
            assert!(result.is_ok(), "{result:?}");
        },
    );
}

#[test]
fn shared_budgets() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, sess| {
            let first = [
                Rc::new(Cell::new(None)),
                Rc::new(Cell::new(None)),
                Rc::new(Cell::new(None)),
            ];
            let app = Metered {
                a: Budget {
                    first: Rc::clone(&first[0]),
                    marker: PhantomData,
                    _pinned: PhantomPinned,
                },
                b: Budget {
                    first: Rc::clone(&first[1]),
                    marker: PhantomData,
                    _pinned: PhantomPinned,
                },
                c: Budget {
                    first: Rc::clone(&first[2]),
                    marker: PhantomData,
                    _pinned: PhantomPinned,
                },
            };
            let result = PROPAGATE.run(sess, app, TIMEOUT, |app| {
                app.drive((), Ready::new(()))
                    .expect("priority fiber stalled");
            });
            assert!(result.is_ok(), "application teardown");
            assert_eq!(
                first.map(|value| value.get()),
                [Some((254, 253)), Some((1, 1)), Some((1, 1))]
            );
        },
        |result| {
            assert!(result.is_ok(), "{result:?}");
        },
    );
}

#[test]
fn routes_active_owners() {
    ().run(
        native::CONFIG,
        (),
        (),
        &mut native::Report,
        |_, _, session| {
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
            let nested = Dispatcher::default();
            let calls = [
                Rc::clone(&nested.a.calls.activate),
                Rc::clone(&nested.b.calls.activate),
                Rc::clone(&nested.c.calls.activate),
            ];
            absent.activate();
            ready.activate();
            PROPAGATE
                .run(
                    session,
                    Branch {
                        first: Optional { optional: None },
                        second: nested,
                    },
                    TIMEOUT,
                    |app| app.drive((), Ready::new(())).expect("wake turn"),
                )
                .expect("application teardown");
            assert_eq!(calls.map(|count| count.get()), [1, 1, 0]);

            let repeated = Counter::default();
            let phases = [
                Rc::clone(&repeated.calls.install),
                Rc::clone(&repeated.calls.shutdown),
                Rc::clone(&repeated.calls.finish),
                Rc::clone(&repeated.calls.tick),
            ];
            let rejected: Result<(), session::Error<()>> = PROPAGATE.run(
                session,
                Branch {
                    first: Optional {
                        optional: Some(repeated),
                    },
                    second: Dispatcher::default(),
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
            assert_eq!(phases.map(|count| count.get()), [1, 1, 1, 0]);
        },
        |result| {
            assert!(result.is_ok(), "{result:?}");
        },
    );
}
