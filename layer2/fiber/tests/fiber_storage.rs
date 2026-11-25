use dope_fiber::task::storage::{fixed::local::Removal, scope::Scope};

use crate::common::runtime::profile;
pub mod common;

use std::{cell::Cell, pin::pin, ptr::NonNull, rc::Rc, task};

use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule,
};
use dope_fiber::{
    context::{Context, raw::Live},
    task::storage::fixed,
};
use dope_test::alloc::Tracker;

use crate::common::{
    runtime,
    storage::{
        self,
        stores::*,
        streams::{Producer, State},
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn updates_pinned_stream() {
    let observed = Rc::new(Cell::new((0, true)));
    let updated = Rc::new(Cell::new((0, true)));
    let mut stores = pin!(fixed::Slab::<'_, Pinned, 1, Domain>::new());
    let allocations = Tracker::during(|| {
        Scope::with(stores.as_mut(), |mut stores| {
            let task = stores
                .insert(Pinned {
                    address: Cell::new(None),
                    observed: observed.clone(),
                })
                .expect("stream slot");
            {
                let mut member = stores.entry(&task).expect("live stream");
                let fiber = member.value();
                let address = NonNull::from(fiber.as_ref().get_ref());
                let fields = fiber.project();
                fields.address.set(Some(address));
                *fields.observed = updated.clone();
            }
            assert!(stores.remove(task) == Removal::Removed);
        });
    });
    assert_eq!(allocations, (0, 0));
    assert_eq!(updated.get(), (1, true));
}

#[test]
fn deferred_completion() {
    let mut reports = Vec::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        profile::Tasks,
    >())
    .with_turn(
        |turn, mut driver| {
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
                Scope::with(slab.as_mut(), |mut slab| {
                    for (complete, take) in [(false, false), (true, false), (true, true)] {
                        observed.set((0, true));
                        drops.set(0);
                        let id = {
                            let id = slab
                                .insert(Deferred::Live(Complete {
                                    pinned: Pinned {
                                        address: Cell::new(None),
                                        observed: observed.clone(),
                                    },
                                    output: Some(DropOutput {
                                        drops: drops.clone(),
                                    }),
                                    pending: true,
                                }))
                                .expect("task slot");
                            let mut member = slab.entry(&id).expect("live task");
                            let remaining = turn.turn().app().remaining();
                            let task::Poll::Pending = ({
                                let context = ::core::pin::pin!(Context::new(
                                    root.target(),
                                    turn.turn().app(),
                                    driver.reborrow(),
                                ));
                                storage::next(unsafe { Live::new(member.value()) }, context)
                            }) else {
                                panic!("pending task");
                            };
                            assert_eq!(turn.turn().app().remaining(), remaining - 1);
                            if complete {
                                let task::Poll::Ready(Some(())) = ({
                                    let context = ::core::pin::pin!(Context::new(
                                        root.target(),
                                        turn.turn().app(),
                                        driver.reborrow(),
                                    ));
                                    storage::next(unsafe { Live::new(member.value()) }, context)
                                }) else {
                                    panic!("completed task");
                                };
                                assert_eq!(observed.get(), (1, true));
                                assert_eq!(turn.turn().app().remaining(), remaining - 2);
                            }
                            drop(member);
                            id
                        };
                        assert!(slab.capacity() == fixed::Capacity::Full);
                        assert_eq!(drops.get(), 0);
                        let remaining = turn.turn().app().remaining();
                        let mut member = slab.entry(&id).expect("retained task");
                        assert_eq!(
                            matches!(member.value().as_ref().get_ref(), Deferred::Head(_)),
                            complete
                        );
                        let output = if take {
                            let DeferredProjection::Head(output) = member.value().project() else {
                                panic!("retained output");
                            };
                            let output = output.take().expect("one output");
                            member.discard();
                            Some(output)
                        } else {
                            member.discard();
                            None
                        };
                        assert_eq!(turn.turn().app().remaining(), remaining);
                        assert_eq!(observed.get(), (1, true));
                        assert!(slab.capacity() == fixed::Capacity::Available);
                        assert_eq!(drops.get(), usize::from(!take));
                        drop(output);
                        assert_eq!(drops.get(), 1);
                    }
                });
            });
            assert_eq!(activity, (0, 0));
            let state = State::default();
            {
                let mut slab = pin!(fixed::Slab::<'_, _, 1, Domain>::new());
                Scope::with(slab.as_mut(), |mut slab| {
                    let id = slab
                        .insert(dope_fiber::abi::Task::new(Producer::new(&state, true, 7)))
                        .expect("stream slot");
                    for expected in [task::Poll::Pending, task::Poll::Ready(Ok(7))] {
                        let mut member = slab.entry(&id).expect("live stream");
                        turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                            let poll = {
                                let context = ::core::pin::pin!(Context::new(
                                    root.target(),
                                    share.work(),
                                    driver.reborrow(),
                                ));
                                storage::next(unsafe { Live::new(member.value()) }, context)
                            };
                            assert_eq!(poll, expected.map(Some));
                            assert_eq!(share.work().remaining(), 0);
                        });
                    }
                    let mut member = slab.entry(&id).expect("live stream");
                    let task::Poll::Ready(None) = ({
                        let context = ::core::pin::pin!(Context::new(
                            root.target(),
                            turn.turn().app(),
                            driver.reborrow(),
                        ));
                        storage::next(unsafe { Live::new(member.value()) }, context)
                    }) else {
                        panic!("ended stream");
                    };
                    assert_eq!((state.polls.get(), state.drops.get()), (3, 1));
                    drop(member);
                    assert!(slab.capacity() == fixed::Capacity::Full);
                    slab.entry(&id).expect("ended slot").discard();
                    assert!(slab.capacity() == fixed::Capacity::Available);
                });
            }
            assert_eq!(state.drops.get(), 1);
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}
