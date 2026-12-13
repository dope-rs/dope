use std::{cell::Cell, pin::pin, ptr::NonNull, rc::Rc, task::Poll};

use dope::core::driver::settings::Config;
use dope_fiber::task::{
    context::{Context, Continue},
    storage::{Scope, fixed},
};
use dope_test::{alloc::Tracker, harness::Executor, turn::Harness};
use o3::base::cell::region;

pub mod common;
use common::{runtime::profile, storage::stores::*};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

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
            let mut slab = pin!(fixed::Slab::<'_, Option<Deferred>, 1, Domain>::new());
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
                            .insert(Some(Deferred::Live(Some(child))));
                        for expected in [Poll::Pending, Poll::Ready(Some(Ok(())))]
                            .into_iter()
                            .take(1 + usize::from(complete))
                        {
                            let left = work.remaining();
                            let mut context = Context::new(root.target(), work, driver);
                            let Continue::Permit(permit) = context.try_continue() else {
                                panic!("work credit");
                            };
                            assert_eq!(
                                context.admitted(permit).poll_stream(member.value()),
                                expected
                            );
                            assert_eq!(work.remaining(), left - 1);
                            if expected.is_ready() {
                                assert_eq!(observed.get(), (1, true));
                            }
                        }
                        drop(member);
                        assert!(slab.capacity() == fixed::Capacity::Full);
                        assert_eq!(drops.get(), 0);
                        let left = work.remaining();
                        let mut member = slab.entry(&id).expect("retained task");
                        let stream = member.value().as_pin_mut().expect("retained stream");
                        let output = match (complete, take, stream.project()) {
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
                        assert!(slab.capacity() == fixed::Capacity::Available);
                        assert_eq!(drops.get(), usize::from(!take));
                        drop(output);
                        assert_eq!(drops.get(), 1);
                    }
                });
            });
        })
        .expect("native lifecycle");
}
