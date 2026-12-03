use std::{array, cell::Cell, rc::Rc};

use dope_test::harness::scenario::TIMEOUT;
use engine::core::executor::{
    InstallError,
    session::{self, Completion},
};

pub mod common;

use common::{
    macros::fairness::{
        AwaitWork, COORD_TARGET, COORD_WINDOWS, Child, Deferred, Eager, IDLE_WINDOW, Limited,
        Nested, Pair, Parent, Rounds, SPARSE_WINDOWS,
        native::{Count, Mixed},
        tree::{self, Absent, Branch, Head, Idle, Owned, Unselected},
    },
    native,
    owners::Guard,
};

#[test]
fn sparse_admitted_turns() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let active = Rc::new(Cell::new(false));
            let counts = array::from_fn::<_, 4, _>(|_| Rc::new(Cell::new(0)));
            let app = Nested {
                first: Pair {
                    first: Eager::new(&active, &counts[0]),
                    second: Eager::new(&active, &counts[1]),
                },
                second: Pair {
                    first: Eager::new(&active, &counts[2]),
                    second: Eager::new(&active, &counts[3]),
                },
            };
            session
                .with_quiesce(&mut report, app, TIMEOUT, |mut app| {
                    let snapshot = app
                        .drive_on(TIMEOUT, Rounds::new(&SPARSE_WINDOWS, &active, &counts))
                        .expect("bounded sparse turns")
                        .expect("remaining application credit");
                    assert_eq!(snapshot.len(), SPARSE_WINDOWS.len());
                    let mut previous = [0; 4];
                    let mut cycle = previous;
                    for (index, (current, left)) in snapshot.iter().zip(SPARSE_WINDOWS).enumerate()
                    {
                        let used: usize = current.iter().zip(previous).map(|(a, b)| a - b).sum();
                        assert_eq!(used, left + 1);
                        if (index + 1) % counts.len() == 0 {
                            assert!(
                                current.iter().zip(cycle).all(|(a, b)| *a > b),
                                "{snapshot:?}"
                            );
                            cycle = *current;
                        }
                        previous = *current;
                    }
                })
                .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn coordinated_progress() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let active = Rc::new(Cell::new(false));
            let counts = array::from_fn::<_, 2, _>(|_| Rc::new(Cell::new(0)));
            let app = Parent {
                child: Child {
                    active: Rc::clone(&active),
                    count: Rc::clone(&counts[1]),
                },
                active: Rc::clone(&active),
                count: Rc::clone(&counts[0]),
            };
            session
                .with_quiesce(&mut report, app, TIMEOUT, |mut app| {
                    let snapshot = app
                        .drive_on(TIMEOUT, Rounds::new(&COORD_WINDOWS, &active, &counts))
                        .expect("bounded coordinator turns")
                        .expect("remaining application credit");
                    assert!(
                        snapshot
                            .last()
                            .is_some_and(|counts| counts.iter().all(|count| *count > 0)),
                        "{snapshot:?}",
                    );
                })
                .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn refunded_coord_resumes() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let observed = Rc::new(Deferred::default());
            let app = Limited {
                child: Child {
                    active: Rc::new(Cell::new(false)),
                    count: Rc::new(Cell::new(0)),
                },
                observed: Rc::clone(&observed),
            };
            session
                .with_quiesce(&mut report, app, TIMEOUT, |mut app| {
                    let calls = app
                        .drive_on(TIMEOUT, AwaitWork { observed })
                        .expect("exhausted coordinator resumes without a root wake");
                    assert_eq!(calls, COORD_TARGET);
                })
                .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn idle_tree() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let active = Rc::new(Cell::new(false));
            let counts = array::from_fn::<_, 130, _>(|_| Rc::new(Cell::new(0)));
            let nodes = array::from_fn(|index| Rc::clone(&counts[index]));
            let app = Branch {
                first: Head {
                    tree: tree::new(&active, &nodes),
                    active: Rc::clone(&active),
                    count: Rc::clone(&counts[128]),
                },
                second: Idle {
                    active: Rc::clone(&active),
                    count: Rc::clone(&counts[129]),
                },
            };
            session
                .with_quiesce(&mut report, app, TIMEOUT, |mut app| {
                    let snapshot = app
                        .drive_on(TIMEOUT, Rounds::new(&IDLE_WINDOW, &active, &counts))
                        .expect("one idle coordinator pass")
                        .expect("remaining application credit");
                    assert_eq!(snapshot, [[1; 130]]);
                })
                .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn absent_tree() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let active = Rc::new(Cell::new(false));
            let counts = array::from_fn::<_, 129, _>(|_| Rc::new(Cell::new(0)));
            let nodes = array::from_fn(|index| Rc::clone(&counts[index]));
            let app = Absent {
                first: Head {
                    tree: tree::new(&active, &nodes),
                    active: Rc::clone(&active),
                    count: Rc::clone(&counts[128]),
                },
                second: None,
            };
            session
                .with_quiesce(&mut report, app, TIMEOUT, |mut app| {
                    let snapshot = app
                        .drive_on(TIMEOUT, Rounds::new(&IDLE_WINDOW, &active, &counts))
                        .expect("one pass with an absent subtree")
                        .expect("remaining application credit");
                    assert_eq!(snapshot, [[1; 129]]);
                })
                .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn reject_live_limit() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let drops = Cell::new(0);
            let entered = Cell::new(false);
            let active = Rc::new(Cell::new(false));
            let count = Rc::new(Cell::new(0));
            let nodes = array::from_fn(|_| Rc::clone(&count));
            let app = Owned {
                app: Head {
                    tree: Head {
                        tree: Branch {
                            first: tree::new(&active, &nodes),
                            second: tree::new(&active, &nodes),
                        },
                        active: Rc::clone(&active),
                        count: Rc::clone(&count),
                    },
                    active,
                    count,
                },
                guard: Guard(&drops),
            };
            let result = session.with_quiesce(&mut report, app, TIMEOUT, |_| {
                entered.set(true);
            });
            assert!(matches!(
                result,
                Err(session::Error::Install {
                    cause: InstallError::Coordinators {
                        count,
                        limit: 256,
                    },
                    disarm: None,
                }) if count.get() == 258
            ));
            assert!(!entered.get());
            assert_eq!(drops.get(), 1);
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn unselected_tree() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let start = session.driver().driver_ref().clock().now().into();
            let active = Rc::new(Cell::new(false));
            let counts = array::from_fn::<_, 256, _>(|_| Rc::new(Cell::new(0)));
            let first = array::from_fn(|index| Rc::clone(&counts[index]));
            let second = array::from_fn(|index| Rc::clone(&counts[index + 128]));
            let app = Branch {
                first: Branch {
                    first: tree::new(&active, &first),
                    second: tree::new(&active, &second),
                },
                second: Unselected,
            };
            session
                .with_at_for(&mut report, app, start, TIMEOUT, |mut app| {
                    let fixed = app
                        .drive_on(
                            (start, TIMEOUT),
                            Rounds::new(&IDLE_WINDOW, &active, &counts),
                        )
                        .expect("idle selected coordinators reach a fixed point");
                    assert_eq!(
                        fixed.into_output().expect("remaining application credit"),
                        [[1; 256]]
                    );
                })
                .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}

#[test]
fn native_coord_share() {
    let mut report = Completion::new();
    native::run(
        |mut session| {
            let active = Rc::new(Cell::new(false));
            let counts = array::from_fn::<_, 2, _>(|_| Rc::new(Cell::new(0)));
            let app = Mixed {
                first: Count::new(&active, &counts[0]),
                child: Child {
                    active: Rc::clone(&active),
                    count: Rc::clone(&counts[1]),
                },
            };
            session
            .with_quiesce(&mut report, app, TIMEOUT, |mut app| {
                let snapshot = app
                    .drive_on(
                        TIMEOUT,
                        Rounds::new(&COORD_WINDOWS[..2], &active, &counts),
                    )
                    .expect("mixed coordinator turns")
                    .expect("remaining application credit");
                assert!(
                    matches!(snapshot.as_slice(), [first, total] if {
                        let second = array::from_fn::<_, 2, _>(|index| total[index] - first[index]);
                        first.iter().sum::<usize>() == COORD_WINDOWS[0]
                            && second.iter().sum::<usize>() == COORD_WINDOWS[1]
                            && first.iter().chain(&second).all(|count| *count > 0)
                            && first[0] != first[1]
                            && first[0].cmp(&first[1]) == second[1].cmp(&second[0])
                    }),
                    "{snapshot:?}",
                );
            })
            .expect("application teardown");
        },
        |result| {
            assert!(
                result.is_ok(),
                "{:?}",
                result.as_ref().map_err(dope_test::scope::Error::cause),
            );
        },
    );
}
