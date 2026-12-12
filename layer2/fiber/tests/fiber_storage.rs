use dope::core::executor::task::storage::{Scope, fixed::local::Removal};
use o3::base::cell::region;

use crate::common::runtime::profile;
pub mod common;

use std::{cell::Cell, pin::pin, ptr::NonNull, rc::Rc, task, time::Instant};

use dope::core::driver::{schedule::clock::Sample, settings::Config};
use dope::core::executor::task::{
    context::{Context, Continue},
    storage::fixed,
};
use dope_test::alloc::Tracker;
use dope_test::{fibers::Harness, harness::Executor};

use crate::common::storage::stores::*;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn updates_pinned_stream() {
    let observed = Rc::new(Cell::new((0, true)));
    let updated = Rc::new(Cell::new((0, true)));
    let mut stores = pin!(fixed::Slab::<'_, Pinned, 1, Domain>::new());
    Tracker::no_alloc(|| {
        region::Seed::scope(&mut stores, |seed, source| {
            let token = seed.token();
            let source = source.as_mut();
            let mut stores = Scope::new(source, token);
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
            assert!(stores.remove(task) == Removal::Removed);
        });
    });
    assert_eq!(updated.get(), (1, true));
}

#[test]
fn deferred_completion() {
    {
        let config = Config::for_profile::<profile::Tasks>();
        Executor((), config)
            .try_clean::<()>(|core, (), _| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(Instant::now()));
                let driver = context.context();
                let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
                let observed = Rc::new(Cell::new((0, true)));
                let drops = Rc::new(Cell::new(0));
                let mut slab = pin!(fixed::Slab::<'_, Deferred, 1, Domain>::new());
                Tracker::no_alloc(|| {
                    region::Seed::scope(&mut slab, |seed, source| {
                        let token = seed.token();
                        let source = source.as_mut();
                        let mut slab = Scope::new(source, token);
                        for (complete, take) in [(false, false), (true, false), (true, true)] {
                            observed.set((0, true));
                            drops.set(0);
                            let id = {
                                let (id, mut member) = slab.admit().expect("task slot").insert(
                                    Deferred::Live(Complete {
                                        pinned: Pinned {
                                            address: Cell::new(None),
                                            observed: observed.clone(),
                                        },
                                        output: Some(DropOutput {
                                            drops: drops.clone(),
                                        }),
                                        pending: true,
                                    }),
                                );
                                let left = turn.turn().app().remaining();
                                for step in 0..=usize::from(complete) {
                                    let result = {
                                        let mut context = Context::new(
                                            root.target(),
                                            turn.turn().app(),
                                            &mut *driver,
                                        );
                                        match context.try_continue() {
                                            Continue::Exhausted => task::Poll::Pending,
                                            Continue::Permit(permit) => {
                                                let admit = context.admitted(permit);
                                                // SAFETY: this anchored Deferred retains its child;
                                                // completion replaces and drops that child before yielding.
                                                unsafe { admit.advance(member.value()) }
                                            }
                                        }
                                    };
                                    assert_eq!(
                                        result,
                                        if step == 0 {
                                            task::Poll::Pending
                                        } else {
                                            task::Poll::Ready(Some(Ok(())))
                                        }
                                    );
                                    assert_eq!(turn.turn().app().remaining(), left - 1 - step);
                                    if step != 0 {
                                        assert_eq!(observed.get(), (1, true));
                                    }
                                }
                                drop(member);
                                id
                            };
                            assert!(slab.capacity() == fixed::Capacity::Full);
                            assert_eq!(drops.get(), 0);
                            let left = turn.turn().app().remaining();
                            let mut member = slab.entry(&id).expect("retained task");
                            assert_eq!(
                                matches!(member.value().as_ref().get_ref(), Deferred::Head(_)),
                                complete
                            );
                            let output = if take {
                                let output = match member.value().project() {
                                    DeferredProjection::Head(output) => output.take(),
                                    DeferredProjection::Live(_) => None,
                                };
                                assert!(output.is_some(), "retained output");
                                member.discard();
                                output
                            } else {
                                member.discard();
                                None
                            };
                            assert_eq!(turn.turn().app().remaining(), left);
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
}
