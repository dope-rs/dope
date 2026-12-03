use dope::core::driver::schedule::clock::Sample;
use dope::core::executor::Build as _;
use o3::{base::cell::region, depot::capacity::Count};
use std::{num::NonZero, ops::ControlFlow, pin, task::Poll, time::Instant};

use dope::core::driver::{
    settings::Config,
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::{
        self,
        ready::task::owner::{Capacity, Generation, Lane, Owner, Scope::Exact},
    },
};
use dope::core::executor::task::{
    Ready,
    context::wake::RootWaker,
    storage::{
        fixed::{
            local::Removal,
            schedule::{Storage, queue::RetireError, result::Selection},
        },
        scope::Scope,
    },
};
use dope_test::{alloc::Tracker, reclaim::Events};

pub mod common;
use common::{
    runtime::profile,
    storage::{
        policies::{Domain, owner},
        streams::{Failure, Mixed, MixedProjection, Producer, State},
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn resumes_held_items() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<profile::Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(
                    Instant::now(),
                ));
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
                let parent = RootWaker::from(root.target());
                let state = State::default();
                let fresh = State::default();
                let pool = Storage::<'_, Mixed<'_, '_>, Domain, u8, owner::Tasks>::try_owned(
                    Count::new(1),
                    Capacity::new(NonZero::<u32>::MIN),
                )
                .expect("mixed storage");
                let mut plane = pin::pin!(pool);
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let owner = Owner::from(owner::Stamp(
                        Lane::from(SlotIndex::ZERO),
                        Generation::from_u32(0),
                    ));
                    assert!(plane.as_ref().owners().register(owner).is_ok());
                    let allocs = Tracker::during(|| {
                        for cancel in [true, false] {
                            let fixed = plane
                                .try_admit(owner, parent)
                                .ok()
                                .expect("fixed admission")
                                .insert((
                                    Mixed::Fixed(Ready::new(())),
                                    0,
                                ));

                            let mut entry = plane.entry(&fixed).expect("fixed member");
                            assert!(matches!(entry.value().as_ref().get_ref(), Mixed::Fixed(_)));
                            if cancel {
                                entry.discard();
                                assert!(plane.try_admit(owner, parent).is_ok());
                                assert!(matches!(
                                    plane.as_mut().select(Exact(owner), turn.turn().app()),
                                    Selection::Idle
                                ));
                                continue;
                            }
                            drop(entry);
                            assert!(plane.try_admit(owner, parent).is_err());
                            let Selection::Ready(selected) =
                                plane.as_mut().select(Exact(owner), turn.turn().app())
                            else {
                                panic!("fixed work");
                            };
                            assert!(matches!(
                                {
                                    let outcome = Mixed::step(selected, &mut *driver);
                                    plane.as_mut().wake(Exact(owner));
                                    outcome
                                },
                                (0, Poll::Ready(ControlFlow::Break(Some(()))))
                            ));
                        }
                        let id = plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("stream admission")
                            .insert((
                                Mixed::Stream {
                                    producer: Producer::new(&state, true, 7),
                                    held: false,
                                },
                                41,
                            ));
                        let Selection::Ready(selected) =
                            plane.as_mut().select(Exact(owner), turn.turn().app())
                        else {
                            panic!("initial stream work");
                        };
                        assert!(matches!(
                            {
                                let outcome = Mixed::step(selected, &mut *driver);
                                plane.as_mut().wake(Exact(owner));
                                outcome
                            },
                            (41, Poll::Pending)
                        ));
                        assert_eq!(state.polls.get(), 1);
                        assert!(matches!(
                            plane.as_mut().select(Exact(owner), turn.turn().app()),
                            Selection::Idle
                        ));
                        state.wake.get().expect("pending stream wake").wake();
                        {
                            let work = turn.turn().app();
                            let _share = work.share::<{ schedule::LIMIT }>();
                            let Selection::Ready(selected) =
                                plane.as_mut().select(Exact(owner), work)
                            else {
                                panic!("woken stream work");
                            };
                            assert!(matches!(
                                {
                                    let outcome = Mixed::step(selected, &mut *driver);
                                    plane.as_mut().wake(Exact(owner));
                                    outcome
                                },
                                (41, Poll::Ready(ControlFlow::Continue(Ok(7))))
                            ));
                            assert_eq!(work.remaining(), 0);
                        }
                        assert_eq!(state.polls.get(), 2);
                        assert_eq!(state.drops.get(), 0);
                        assert!(plane.try_admit(owner, parent).is_err());

                        state.wake.get().expect("held stream wake").wake();
                        {
                            let work = turn.turn().app();
                            let _share = work.share::<{ schedule::LIMIT }>();
                            let selected = match plane.as_mut().select(Exact(owner), work) {
                                Selection::Ready(selected) => {
                                    Some(Mixed::step(selected, &mut *driver))
                                }
                                Selection::Idle | Selection::Yielded => None,
                            };
                            if let Some(outcome) = selected {
                                plane.as_mut().wake(Exact(owner));
                                assert!(matches!(outcome, (41, Poll::Pending)));
                            }
                            assert_eq!(work.remaining(), 0);
                        }
                        assert_eq!(state.polls.get(), 2, "held wake cannot poll the producer");
                        assert!(matches!(
                            plane.as_mut().select(Exact(owner), turn.turn().app()),
                            Selection::Idle
                        ));

                        {
                            let mut entry = plane.entry(&id).expect("held stream");
                            let MixedProjection::Stream { producer, .. } = entry.value().project()
                            else {
                                panic!("stream phase");
                            };
                            producer.update(Err(Failure(9)));
                        }
                        assert!(matches!(
                            plane.as_mut().select(Exact(owner), turn.turn().app()),
                            Selection::Idle
                        ));
                        assert!(Mixed::resume(plane.entry(&id)));
                        assert!(!Mixed::resume(plane.entry(&id)));
                        let Selection::Ready(selected) =
                            plane.as_mut().select(Exact(owner), turn.turn().app())
                        else {
                            panic!("resumed stream work");
                        };
                        assert!(matches!(
                            {
                                let outcome = Mixed::step(selected, &mut *driver);
                                plane.as_mut().wake(Exact(owner));
                                outcome
                            },
                            (41, Poll::Ready(ControlFlow::Continue(Err(Failure(9)))))
                        ));
                        assert_eq!(state.polls.get(), 3);
                        assert!(plane.try_admit(owner, parent).is_err());
                        assert!(Mixed::resume(plane.entry(&id)));
                        let Selection::Ready(selected) =
                            plane.as_mut().select(Exact(owner), turn.turn().app())
                        else {
                            panic!("stream EOF work");
                        };
                        assert!(matches!(
                            {
                                let outcome = Mixed::step(selected, &mut *driver);
                                plane.as_mut().wake(Exact(owner));
                                outcome
                            },
                            (41, Poll::Ready(ControlFlow::Break(None)))
                        ));
                        assert_eq!(state.polls.get(), 4);
                        assert_eq!(state.drops.get(), 1);
                        assert!(plane.try_admit(owner, parent).is_ok());

                        let current = plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("reused stream slot")
                            .insert((
                                Mixed::Stream {
                                    producer: Producer::new(&fresh, false, 8),
                                    held: false,
                                },
                                42,
                            ));
                        assert!(plane.entry(&id).is_none());
                        assert!(matches!(plane.remove(current), Removal::Removed));
                        assert_eq!(fresh.polls.get(), 0);
                        assert_eq!(fresh.drops.get(), 1);
                    });
                    assert_eq!(allocs, (0, 0));
                });
                assert_eq!(state.drops.get(), 1);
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

#[test]
fn retains_stream_owner() {
    {
        let mut reports = Events(Vec::new());
        ().run(
            Config::for_profile::<profile::Tasks>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(
                    Instant::now(),
                ));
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
                let parent = RootWaker::from(root.target());
                let states = [State::default(), State::default()];
                let plane = Storage::<'_, Mixed<'_, '_>, Domain, u8, owner::Tasks>::try_owned(
                    Count::new(2),
                    Capacity::new(NonZero::new(2).expect("owner capacity")),
                )
                .expect("owner storage");
                let mut plane = pin::pin!(plane);
                let owners = [0, 1].map(|lane| {
                    Owner::from(owner::Stamp::try_new(lane, 0).expect("owner identity"))
                });
                region::Token::scope_pinned(plane.as_mut(), |token, source| {
                    let mut plane = Scope::new(source, token);
                    let allocs = Tracker::during(|| {
                        let [first, second] = [0, 1].map(|index| {
                            assert!(plane.as_ref().owners().register(owners[index]).is_ok());
                            plane
                                .try_admit(owners[index], parent)
                                .ok()
                                .expect("owned stream admission")
                                .insert((
                                    Mixed::Stream {
                                        producer: Producer::new(&states[index], false, index as u8),
                                        held: false,
                                    },
                                    index as u8,
                                ))
                        });
                        for index in [0, 1] {
                            let Selection::Ready(selected) = plane
                                .as_mut()
                                .select(Exact(owners[index]), turn.turn().app())
                            else {
                                panic!("owned stream work");
                            };
                            let outcome = Mixed::step(selected, &mut *driver);
                            assert!(matches!(outcome,
                                (target, Poll::Ready(ControlFlow::Continue(Ok(value))))
                                    if target == index as u8 && value == target));
                            assert!(matches!(
                                plane.as_ref().owners().try_retire(owners[index]),
                                Err(RetireError::Busy { owner, tasks })
                                    if owner == owners[index] && tasks.nonzero().get() == 1
                            ));
                        }
                        assert_eq!(
                            states[0].polls.get(),
                            1,
                            "other owner made progress while held"
                        );
                        assert!(Mixed::resume(plane.entry(&first)));
                        assert!(matches!(
                            plane.as_mut().select(Exact(owners[1]), turn.turn().app()),
                            Selection::Idle
                        ));
                        let Selection::Ready(selected) =
                            plane.as_mut().select(Exact(owners[0]), turn.turn().app())
                        else {
                            panic!("original owner resumed");
                        };
                        let outcome = Mixed::step(selected, &mut *driver);
                        assert!(matches!(
                            outcome,
                            (0, Poll::Ready(ControlFlow::Break(None)))
                        ));
                        assert_eq!(states[0].drops.get(), 1);
                        assert!(plane.as_ref().owners().try_retire(owners[0]).is_ok());
                        assert!(matches!(plane.remove(second), Removal::Removed));
                        assert_eq!(states[1].polls.get(), 1);
                        assert_eq!(states[1].drops.get(), 1);
                        assert!(plane.as_ref().owners().try_retire(owners[1]).is_ok());
                    });
                    assert_eq!(allocs, (0, 0));
                });
                assert_eq!([states[0].drops.get(), states[1].drops.get()], [1, 1]);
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
