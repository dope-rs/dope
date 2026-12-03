use o3::base::cell::region;
use dope::core::executor::Build as _;
use dope::core::executor::task::storage::{fixed::local::Removal, scope::Scope};

use crate::common::runtime::profile;
pub mod common;

use std::{cell::Cell, pin::pin, ptr::NonNull, rc::Rc, task, time::Instant};

use dope::core::driver::{
    settings::Config,
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::clock::Sample,
};
use dope::core::executor::task::{
    context::{Context, Continue, raw},
    storage::fixed,
};
use dope_test::{alloc::Tracker, reclaim::Events};

use crate::common::storage::stores::*;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn updates_pinned_stream() {
    let observed = Rc::new(Cell::new((0, true)));
    let updated = Rc::new(Cell::new((0, true)));
    let mut stores = pin!(fixed::Slab::<'_, Pinned, 1, Domain>::new());
    let allocs = Tracker::during(|| {
        region::Token::scope_pinned(stores.as_mut(), |token, source| {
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
    assert_eq!(allocs, (0, 0));
    assert_eq!(updated.get(), (1, true));
}

#[test]
fn deferred_completion() {
    {
        let config = Config::for_profile::<profile::Tasks>();
        {
            let mut reports = Events(Vec::new());
            ().run(
                config,
                (),
                (),
                &mut reports,
                |(), _, core| {
                    let (_, context, schedule) = core.split();
                    let turn = schedule.begin_at(Sample::new(Instant::now()));
                    let driver = context.context();
                    let core = driver.driver_ref();
                    let root = core
                        .ready()
                        .make_slot(
                            core.targets::<KeyTag<0>>()
                                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                                .dispatch(),
                        )
                        .expect("ready slot");
                    let observed = Rc::new(Cell::new((0, true)));
                    let drops = Rc::new(Cell::new(0));
                    let mut slab = pin!(fixed::Slab::<'_, Deferred, 1, Domain>::new());
                    let activity = Tracker::during(|| {
                        region::Token::scope_pinned(
                            slab.as_mut(),
                            |token, source| {
                                let mut slab = Scope::new(source, token);
                                for (complete, take) in
                                    [(false, false), (true, false), (true, true)]
                                {
                                    observed.set((0, true));
                                    drops.set(0);
                                    let id = {
                                        let (id, mut member) = slab
                                            .admit()
                                            .expect("task slot")
                                            .insert(Deferred::Live(Complete {
                                                pinned: Pinned {
                                                    address: Cell::new(None),
                                                    observed: observed.clone(),
                                                },
                                                output: Some(DropOutput {
                                                    drops: drops.clone(),
                                                }),
                                                pending: true,
                                            }));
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
                                                        unsafe {
                                                            raw::poll_next(member.value(), admit)
                                                        }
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
                                            assert_eq!(
                                                turn.turn().app().remaining(),
                                                left - 1 - step
                                            );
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
                                        matches!(
                                            member.value().as_ref().get_ref(),
                                            Deferred::Head(_)
                                        ),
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
                            },
                        );
                    });
                    assert_eq!(activity, (0, 0));
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(
                reports.0.is_empty(),
                "unexpected reclaimed operations: {:?}",
                reports.0
            );
        };
    }
}
