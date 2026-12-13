use engine::core::executor::root::Runner as _;
use std::{array, cell::Cell, iter};

use dope_test::harness::{Executor, scenario::TIMEOUT};
use engine::core::executor::{
    InstallError,
    session::{self, PROPAGATE},
};

pub mod common;

use common::{
    macros::fairness::{
        COORD_TARGET, COORD_WINDOWS, Deferred, Head, Limited, SPARSE_WINDOWS, Samples,
        native::Eager,
        tree::{Absent, Branch, Owned, Tree, Unselected},
    },
    native,
    owners::Guard,
};

#[test]
fn sparse_admitted_turns() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, s: &mut Samples<4>, _| {
        let app = Branch {
            first: Branch {
                first: Eager::<0>::new(s.record(0)),
                second: Eager::<1>::new(s.record(1)),
            },
            second: Branch {
                first: Eager::<2>::new(s.record(2)),
                second: Eager::<3>::new(s.record(3)),
            },
        };
        let snapshot = s
            .try_run(session, app, TIMEOUT, &SPARSE_WINDOWS)
            .expect("sparse turns")
            .expect("remaining credit");
        assert_eq!(snapshot.len(), SPARSE_WINDOWS.len());
        let mut previous = [0; 4];
        let mut cycle = previous;
        for (index, (current, left)) in snapshot.iter().zip(SPARSE_WINDOWS).enumerate() {
            let used: usize = current.iter().zip(previous).map(|(a, b)| a - b).sum();
            assert_eq!(used, left + 1);
            if (index + 1) % current.len() == 0 {
                assert!(
                    current.iter().zip(cycle).all(|(a, b)| *a > b),
                    "{snapshot:?}"
                );
                cycle = *current;
            }
            previous = *current;
        }
    })
}

#[test]
fn coordinated_progress() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, s: &mut Samples<2>, _| {
        let app = Head::<_, true> {
            tree: s.child::<true>(1),
            record: s.record(0),
        };
        let snapshot = s
            .try_run(session, app, TIMEOUT, &COORD_WINDOWS)
            .expect("coordinator turns")
            .expect("remaining credit");
        assert!(
            snapshot
                .last()
                .is_some_and(|counts| counts.iter().all(|count| *count > 0)),
            "{snapshot:?}",
        );
    })
}

#[test]
fn refunded_coord_resumes() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, s: &mut Samples<1>, _| {
        let observed = Deferred::default();
        let app = Limited {
            child: s.child(0),
            observed: &observed,
        };
        PROPAGATE
            .run(session, app, TIMEOUT, |app| {
                let calls = app
                    .run_turns(TIMEOUT, &observed)
                    .expect("exhausted coordinator resumes without a root wake");
                assert_eq!(calls, COORD_TARGET);
            })
            .expect("application teardown");
    })
}

#[test]
fn idle_and_absent_trees() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(
        &mut native::Report,
        |session, samples: &mut (Samples<130>, Samples<129>, Samples<256>), _| {
            let (idle, absent, full) = samples;
            let app = Branch {
                first: idle.head(),
                second: idle.child::<false>(129),
            };
            let window = &COORD_WINDOWS[..1];
            let result = idle.try_run(session, app, TIMEOUT, window);
            assert_eq!(result.expect("idle").expect("remaining credit"), [[1; 130]]);

            let app = Absent {
                first: absent.head(),
                second: None,
            };
            let result = absent.try_run(session, app, TIMEOUT, window);
            assert_eq!(
                result.expect("absent").expect("remaining credit"),
                [[1; 129]]
            );

            let start = session.driver().driver_ref().clock().now().into();
            let app = Branch {
                first: Branch {
                    first: full.tree(0),
                    second: full.tree(128),
                },
                second: Unselected,
            };
            let result = full.try_run(session, app, (start, TIMEOUT), window);
            assert_eq!(result.expect("full").expect("remaining credit"), [[1; 256]]);
        },
    )
}

#[test]
fn reject_live_limit() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, s: &mut Samples<1>, _| {
        let drops = Cell::new(0);
        let entered = Cell::new(false);
        let record = s.record(0);
        let app = Owned {
            app: Head::<_, false> {
                tree: Head::<_, false> {
                    tree: Branch {
                        first: Tree::new(iter::repeat(record)),
                        second: Tree::new(iter::repeat(record)),
                    },
                    record,
                },
                record,
            },
            guard: Guard(&drops),
        };
        let result = PROPAGATE.run(session, app, TIMEOUT, |_| entered.set(true));
        assert!(matches!(
            result,
            Err(session::Error::Install {
                cause: InstallError::Coordinators { count, limit: 256 },
                disarm: None,
            }) if count.get() == 258
        ));
        assert!(!entered.get());
        assert_eq!(drops.get(), 1);
    })
}

#[test]
fn native_coord_share() -> Result<(), String> {
    Executor((), native::CONFIG).try_run(&mut native::Report, |session, s: &mut Samples<2>, _| {
        let app = Branch {
            first: Eager::<0, true>::new(s.record(0)),
            second: s.child::<true>(1),
        };
        let snapshot = s
            .try_run(session, app, TIMEOUT, &COORD_WINDOWS[..2])
            .expect("mixed turns")
            .expect("remaining credit");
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
}
