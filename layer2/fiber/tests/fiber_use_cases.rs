use dope::core::driver::schedule::ready::wake::store::Slot;
use dope::core::executor::session::PROPAGATE;
use dope_fiber::session::Drive as _;
use dope_fiber::task::{
    context::wake::RootWaker, context::wake::Waker, storage::Scope, storage::fixed::schedule::queue,
};
use dope_test::harness::scenario;
use dope_test::{harness::Executor, turn::Harness};
use o3::base::cell::region;
use o3::base::num::Epoch;
use std::task::Poll;

use crate::common::runtime::profile::Tasks;
pub mod common;

use std::{cell::Cell, num, pin, rc::Rc};

use dope::core::driver::{
    route::{FrameworkTag, indices::SlotIndex, kind},
    schedule::{
        LIMIT,
        ready::node::{
            Error,
            owner::{Owner, Scope::Exact},
        },
    },
    settings::Config,
};
use dope_fiber::task::{
    Ready, batch, batch::Join, batch::Pool, storage::fixed::schedule::result::Selection,
};

use crate::common::{
    schedule::tasks::fixtures::Roots,
    storage::cases::*,
    storage::policies::owner::{self, Stamp},
};

#[test]
#[deny(unsafe_code)]
fn preserves_batch_child() {
    Executor((), Config::for_profile::<Tasks>())
        .try_clean::<()>(|session, (), _| {
            let count = PROPAGATE
                .run(session, (), scenario::TIMEOUT, |app| {
                    app.drive(
                        (),
                        dope_fiber::fiber!('_ => async move {
                            const N: usize = LIMIT;
                            let mut domain = Pool::<N>::acquire().await?;
                            let output = Join::<Ready<()>, N>::from_array(
                                &mut domain,
                                [const { Ready::new(()) }; N],
                            ).await?;
                            Ok::<_, batch::Error>(output.count())
                        }),
                    )
                })
                .expect("batch session")
                .expect("batch drive")
                .expect("batch construction");
            assert_eq!(count, LIMIT);
        })
        .expect("native lifecycle");
}

#[test]
#[deny(unsafe_code)]
fn binds_exact_waker() {
    Executor((), Config::for_profile::<Tasks>())
        .try_clean::<()>(|sess, (), _| {
            let [first, second] = sess.driver().driver_ref().try_roots().expect("root slots");
            let stored = Cell::new(Some(Waker::from(RootWaker::from(first.target()))));
            let same = Waker::from(RootWaker::from(first.target()));
            let distinct = Waker::from(RootWaker::from(second.target()));

            assert!(stored.get().is_some_and(|current| current == same));
            assert!(stored.get().is_some_and(|current| current != distinct));
        })
        .expect("native lifecycle");
}

#[test]
#[deny(unsafe_code)]
fn admits_one_task() {
    for (live, counts) in [(false, &[0, 3, 16385][..]), (true, &[3][..])] {
        Executor((), Config::for_profile::<Tasks>())
            .try_clean::<()>(|core, (), _| {
                let (_, context, schedule) = core.split();
                let turn = (!live).then(|| schedule.begin());
                let driver = context.context();
                let ready = Harness::try_root(driver.driver_ref()).expect("ready slot");
                let parent = RootWaker::from(ready.target());
                for &count in counts {
                    let pool = owner::Tasks::try_pool::<Ready<()>, (), usize, 1>(count);
                    let mut slab = pin::pin!(pool.expect("task pool"));
                    region::Seed::scope(&mut slab, |seed, source| {
                        let mut slab = Scope::new(source.as_mut(), seed.token());
                        let owner = Owner::from(Stamp::try_new(0, 0).expect("owner"));
                        assert!(slab.as_ref().owners().register(owner).is_ok());
                        if !live {
                            assert_eq!(slab.try_admit(owner, parent).is_ok(), count != 0);
                        }
                        let admitted = count.min(3) as usize;
                        for target in 0..admitted {
                            let _id = slab
                                .try_admit(owner, parent)
                                .ok()
                                .expect("fixed task slot")
                                .insert((Ready::new(()), target));
                        }
                        let Some(turn) = &turn else {
                            return;
                        };
                        if count <= 3 {
                            let full = slab
                                .try_admit(owner, parent)
                                .err()
                                .expect("every fixed slot is occupied");
                            assert!(matches!(
                                &full,
                                queue::Error::Task(Error::Capacity { requested, available: 0 })
                                    if *requested == num::NonZero::<usize>::MIN,
                            ));
                        }
                        for expected in 0..admitted {
                            let next = slab.as_mut().select(Exact(owner), turn.turn().app());
                            let admitted = owner::Tasks::ready(next).expect("ready task");
                            let outcome = admitted.poll(driver);
                            slab.try_wake(Exact(owner));
                            assert_eq!(outcome, (expected, Poll::Ready(())));
                        }
                        assert!(matches!(
                            slab.as_mut().select(Exact(owner), turn.turn().app()),
                            Selection::Idle
                        ));
                    });
                }
            })
            .expect("native lifecycle");
    }
}

#[test]
#[deny(unsafe_code)]
fn consumes_exact_wake() {
    Executor((), Config::for_profile::<WakeProfile>())
        .try_clean::<()>(|session, (), _| {
            let wake = Slot::empty();
            let state = Rc::new(WakeState {
                allowed: Cell::new(false),
                polls: Cell::new(0),
                ticks: Cell::new(0),
                foreign: Cell::new(0),
                matched: Cell::new(true),
                polls_before_wake: Cell::new(None),
            });
            let driver = session.driver().driver_ref();
            let target = driver
                .targets::<FrameworkTag<kind::Any>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let slot = (driver.ready().make_slot(target)).expect("ready slot");
            slot.activate();
            let root = Harness::try_root(driver).expect("application ready slot");
            root.activate();
            let result = PROPAGATE.run(
                session,
                WakeProbe {
                    wake: &wake,
                    state: Rc::clone(&state),
                },
                scenario::TIMEOUT,
                |app| {
                    let output = (app.drive(
                        (),
                        WakeFiber {
                            state: state.as_ref(),
                            wake: &wake,
                        },
                    ))
                    .expect("root wake failed");
                    assert_eq!(output, (2, 1))
                },
            );
            assert!(result.is_ok(), "application teardown");
            assert!(state.matched.get());
            assert_eq!(state.polls_before_wake.get(), Some(1));
        })
        .expect("native lifecycle");
}
