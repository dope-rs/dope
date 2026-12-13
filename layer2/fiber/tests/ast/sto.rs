use std::{cell::Cell, pin::pin, ptr::NonNull, rc::Rc, task::Poll};

use dope::core::driver::settings::Config;
use dope_fiber::task::{
    context::{Context, Continue},
    storage::{Scope, fixed},
};
use dope_test::{alloc::Tracker, harness::Executor, turn::Harness};
use o3::base::cell::region;

use crate::common::{runtime::profile, storage::stores::*};


#[test]
fn updates_pinned_stream() {
    let observed = Rc::new(Cell::new((0, true)));
    let updated = Rc::new(Cell::new((0, true)));
    let mut stores = pin!(fixed::Slab::<'_, Pinned, 1, Domain>::new());
    Tracker::no_alloc(|| {
        region::Seed::scope(&mut stores, |seed, source| {
            let mut stores = Scope::new(source.as_mut(), seed.token());
            let (task, mut member) = stores.admit().expect("stream slot").insert(Pinned {
                address: Cell::new(None),
                observed: observed.clone(),
            });
            let fiber = member.value();
            let address = NonNull::from(fiber.as_ref().get_ref());
            let fields = fiber.project();
            fields.address.set(Some(address));
            *fields.observed = updated.clone();
            drop(member);
            stores.entry(&task).expect("pinned stream").discard();
        });
    });
    assert_eq!(updated.get(), (1, true));
}

#[test]
fn deferred_completion() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let work = turn.turn().app();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let observed = Rc::new(Cell::new((0, true)));
            let drops = Rc::new(Cell::new(0));
            let mut slab = pin!(fixed::Slab::<'_, Deferred, 1, Domain>::new());
            Tracker::no_alloc(|| {
                region::Seed::scope(&mut slab, |seed, source| {
                    let mut slab = Scope::new(source.as_mut(), seed.token());
                    for (complete, take) in [(false, false), (true, false), (true, true)] {
                        observed.set((0, true));
                        drops.set(0);
                        let child = Complete {
                            pinned: Pinned {
                                address: Cell::new(None),
                                observed: observed.clone(),
                            },
                            output: Some(DropOutput {
                                drops: drops.clone(),
                            }),
                            pending: true,
                        };
                        let (id, mut member) = slab
                            .admit()
                            .expect("task slot")
                            .insert(Deferred::Live(Some(child)));
                        for step in 0..=usize::from(complete) {
                            let left = work.remaining();
                            let mut context = Context::new(root.target(), work, driver);
                            let Continue::Permit(permit) = context.try_continue() else {
                                panic!("work credit");
                            };
                            let mut stream = member.value();
                            let DeferredProjection::Live(child) = stream.as_mut().project() else {
                                panic!("live child");
                            };
                            let result = context.admitted(permit).poll_slot(child);
                            assert_eq!(result.is_ready(), step == 1);
                            assert_eq!(work.remaining(), left - 1);
                            if let Poll::Ready(output) = result {
                                stream.set(Deferred::Head(Some(output)));
                                assert_eq!(observed.get(), (1, true));
                            }
                        }
                        drop(member);
                        assert!(slab.admit().is_none());
                        assert_eq!(drops.get(), 0);
                        let left = work.remaining();
                        let mut member = slab.entry(&id).expect("retained task");
                        let output = match (complete, take, member.value().project()) {
                            (false, false, DeferredProjection::Live(_))
                            | (true, false, DeferredProjection::Head(_)) => None,
                            (true, true, DeferredProjection::Head(output)) => {
                                Some(output.take().expect("retained output"))
                            }
                            _ => panic!("stream phase"),
                        };
                        member.discard();
                        assert_eq!(work.remaining(), left);
                        assert_eq!(observed.get(), (1, true));
                        assert!(slab.admit().is_some());
                        assert_eq!(drops.get(), usize::from(!take));
                        drop(output);
                        assert_eq!(drops.get(), 1);
                    }
                });
            });
        })
        .expect("native lifecycle");
}
