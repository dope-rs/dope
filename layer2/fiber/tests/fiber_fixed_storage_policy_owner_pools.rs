use dope::core::executor::session::PROPAGATE;
use std::{cell::Cell, num::NonZero, pin, rc::Rc};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::task::owner,
    settings::Config,
};
use dope::core::executor::task::{
    context::wake::RootWaker,
    storage::{
        Scope,
        fixed::{
            local::Removal,
            schedule::{Pool, result::Selection},
        },
    },
};
use dope_test::harness::Executor;
use dope_test::{alloc::Tracker, harness::scenario::TIMEOUT, reclaim::Events};
use o3::{
    base::{cell::region, num::Epoch},
    depot::capacity::Count,
};

pub mod common;
use common::{
    runtime::profile,
    schedule::tasks::fixtures::WakeProbe,
    storage::policies::{
        self,
        owner::{Parents, Resumed, Stamp, Tasks},
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn transfer_rearms_parent() {
    {
        let mut reports = Events(Vec::new());
        Executor((), Config::for_profile::<profile::Tasks>())
            .try_run(&mut reports, |session| {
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
                let plane = Pool::<'_, WakeProbe<'_>, (), usize, Tasks>::try_owned(
                    Count::new(4),
                    owner::Capacity::new(NonZero::new(2).expect("owners")),
                )
                .expect("owner queue");
                let mut plane = pin::pin!(plane);
                let polls = [0, 1, 2, 3].map(|_| Rc::new(Cell::new(0)));
                let wakes = [0, 1, 2, 3].map(|_| Rc::new(Cell::new(None)));
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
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
                        let (_, context, control) = session.split();
                        let turn = control.begin();
                        let driver = context.context();
                        for owner in [1, 1, 0] {
                            let item = match plane
                                .as_mut()
                                .select(owner::Scope::Exact(owners[owner]), turn.turn().app())
                            {
                                Selection::Ready(item) => Some(item),
                                Selection::Idle | Selection::Yielded => None,
                            }
                            .expect("initial task");
                            let _ = policies::poll(item, driver);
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
                        first: Ok(true),
                    };
                    let (observed, alloc) = PROPAGATE
                        .run(session, &mut parents, |app| {
                            Tracker::usage(|| {
                                app.drive_on(
                                    TIMEOUT,
                                    Resumed {
                                        first: true,
                                        polls: &polls[2],
                                    },
                                )
                            })
                        })
                        .expect("parent application");
                    assert_eq!(parents.first, Ok(false), "first parent activation");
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
            })
            .expect("native lifecycle");
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}
