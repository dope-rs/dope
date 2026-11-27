use std::{cell::Cell, num::NonZero, pin, rc::Rc};

use dope::core::{
    driver::{
        route::{Epoch, KeyTag, indices::SlotIndex},
        schedule::{app::step::Flow, ready::task::owner},
    },
    executor::session::Completion,
};
use dope_fiber::{
    context::wake::RootWaker,
    task::storage::{
        fixed::{
            local::Removal,
            schedule::{Storage, result::Selection},
        },
        scope::Scope,
    },
};
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT};
use o3::depot::capacity::Count;

pub mod common;
use common::{
    runtime::{self, profile},
    schedule::tasks::fixtures::WakeProbe,
    storage::policies::owner::{AfterTransfer, Parents, Stamp, Tasks},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn transfer_rearms_parent() {
    let mut reports = Vec::new();
    let mut completion = Completion::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        profile::Tasks,
    >())
    .run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let view = session.driver().driver_ref();
            let targets = view.targets::<KeyTag<0>>();
            let routes = [0, 1].map(|index| {
                targets
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch()
            });
            let roots = routes.map(|route| view.ready().make_slot(route).expect("parent slot"));
            let owners =
                [0, 1].map(|lane| owner::Owner::from(Stamp::try_new(lane, 0).expect("owner")));
            let plane = Storage::<'_, WakeProbe<'_>, (), usize, Tasks>::try_owned(
                Count::new(4),
                owner::Capacity::new(NonZero::new(2).expect("owners")),
            )
            .expect("owner queue");
            let mut plane = pin::pin!(plane);
            let polls = [0, 1, 2, 3].map(|_| Rc::new(Cell::new(0)));
            let wakes = [0, 1, 2, 3].map(|_| Rc::new(Cell::new(None)));
            Scope::with(plane.as_mut(), |mut plane| {
                for owner in owners {
                    assert!(
                        plane.as_ref().owners().register(owner).is_ok(),
                        "registration"
                    );
                }
                let ids = [0, 1, 2, 3].map(|index| {
                    let owner = usize::from(index != 2);
                    plane
                        .try_admit(owners[owner], RootWaker::from(roots[owner].target()))
                        .ok()
                        .expect("task admission")
                        .insert((
                            WakeProbe {
                                polls: polls[index].clone(),
                                wake: wakes[index].clone(),
                            },
                            index,
                        ))
                });
                {
                    let (_, mut driver, mut control) = session.scope().split();
                    let turn = control.begin();
                    for owner in [1, 1, 0] {
                        let item = match plane
                            .as_mut()
                            .select(owner::Scope::Exact(owners[owner]), turn.turn().app())
                        {
                            Selection::Ready(item) => Some(item),
                            Selection::Idle | Selection::Yielded => None,
                        }
                        .expect("initial task");
                        common::storage::policies::poll(item, &mut driver).1.settle(Flow::Yield);
                    }
                    for root in &roots {
                        let _ = root.take();
                    }
                }
                roots[0].target().wake();
                for wake in &wakes[..3] {
                    wake.take().expect("task wake").wake();
                }
                let mut parents = Parents {
                    plane,
                    routes,
                    owners,
                    first: true,
                };
                let (observed, alloc) = session
                    .with_app(&mut completion, &mut parents, |mut app| {
                        Tracker::usage(|| {
                            app.drive_for(
                                TIMEOUT,
                                AfterTransfer {
                                    first: true,
                                    polls: &polls[2],
                                },
                            )
                        })
                    })
                    .expect("parent application");
                assert_eq!(alloc, (0, 0));
                assert_eq!(
                    observed.expect("bounded parent activation"),
                    2,
                    "foreign parent must dispatch after its ingress moved"
                );
                for id in ids {
                    assert!(matches!(parents.plane.remove(id), Removal::Removed));
                }
                for owner in owners {
                    assert!(
                        parents.plane.as_ref().owners().try_retire(owner).is_ok(),
                        "retirement"
                    );
                }
            });
        }),
        |event| reports.push(event),
        runtime::check_scope,
    );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
