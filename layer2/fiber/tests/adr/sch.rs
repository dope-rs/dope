use std::{
    ops::ControlFlow::{Break, Continue},
    pin::pin,
    task::Poll,
};

use dope::core::driver::{
    schedule::{
        self,
        ready::node::owner::{Owner, Scope::Exact},
    },
    settings::Config,
};
use dope_fiber::task::{
    Ready,
    context::wake::RootWaker,
    storage::Scope,
    storage::fixed::schedule::queue::{OwnerCause, OwnerError, RetireCause, RetireError},
    storage::fixed::schedule::result::Selection,
};
use dope_test::{alloc::Tracker, harness::Executor, turn::Harness};
use o3::base::cell::region;

use crate::common::{
    runtime::profile,
    storage::{
        policies::{
            Domain,
            owner::{Stamp, Tasks},
        },
        streams::{Done, Failure, Mixed, MixedProjection, State},
    },
};


#[test]
fn resumes_held_items() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let parent = RootWaker::from(root.target());
            let state = State::default();
            let fresh = State::default();
            let mut plane = pin!(Tasks::try_pool::<Mixed<'_, '_>, Domain, u8, 1>(1).expect("pool"));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                let owner = Owner::from(Stamp::try_new(0, 0).expect("owner"));
                let scope = Exact(owner);
                let work = turn.turn().app();
                assert!(plane.as_ref().owners().register(owner).is_ok());
                Tracker::no_alloc(|| {
                    for cancel in [true, false] {
                        let fixed = plane
                            .try_admit(owner, parent)
                            .ok()
                            .expect("fixed admission")
                            .insert((Mixed::Fixed(Some(Ready::new(()))), 0));

                        let mut entry = plane.entry(&fixed).expect("fixed member");
                        assert!(matches!(
                            entry.value().as_ref().get_ref(),
                            Mixed::Fixed(Some(_))
                        ));
                        if cancel {
                            entry.discard();
                            assert!(plane.try_admit(owner, parent).is_ok());
                            assert!(matches!(
                                plane.as_mut().select(scope, work),
                                Selection::Idle
                            ));
                            continue;
                        }
                        drop(entry);
                        assert!(plane.try_admit(owner, parent).is_err());
                        let item =
                            Tasks::ready(plane.as_mut().select(scope, work)).expect("fixed task");
                        let outcome = Mixed::step(item, driver);
                        plane.try_wake(scope);
                        assert_eq!(outcome, (0, Poll::Ready(Break(Done::Fixed))));
                    }
                    let id = plane
                        .try_admit(owner, parent)
                        .ok()
                        .expect("stream admission")
                        .insert((Mixed::stream(&state, true, 7), 41));
                    let item = Tasks::ready(plane.as_mut().select(scope, work)).expect("stream");
                    let outcome = Mixed::step(item, driver);
                    plane.try_wake(scope);
                    assert_eq!(outcome, (41, Poll::Pending));
                    assert_eq!(state.polls.get(), 1);
                    assert!(matches!(
                        plane.as_mut().select(scope, work),
                        Selection::Idle
                    ));
                    state.wake.get().expect("pending stream wake").wake();
                    {
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let item =
                            Tasks::ready(plane.as_mut().select(scope, work)).expect("woken stream");
                        let outcome = Mixed::step(item, driver);
                        plane.try_wake(scope);
                        assert_eq!(outcome, (41, Poll::Ready(Continue(Ok(7)))));
                        assert_eq!(work.remaining(), 0);
                    }
                    assert_eq!(state.polls.get(), 2);
                    assert_eq!(state.drops.get(), 0);
                    assert!(plane.try_admit(owner, parent).is_err());

                    state.wake.get().expect("held stream wake").wake();
                    {
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let selected = Tasks::ready(plane.as_mut().select(scope, work))
                            .map(|item| Mixed::step(item, driver));
                        if let Some(outcome) = selected {
                            plane.try_wake(scope);
                            assert_eq!(outcome, (41, Poll::Pending));
                        }
                        assert_eq!(work.remaining(), 0);
                    }
                    assert_eq!(state.polls.get(), 2, "held wake cannot poll the producer");
                    assert!(matches!(
                        plane.as_mut().select(scope, work),
                        Selection::Idle
                    ));

                    {
                        let mut entry = plane.entry(&id).expect("held stream");
                        let MixedProjection::Stream(stream) = entry.value().project() else {
                            panic!("stream phase");
                        };
                        stream
                            .select()
                            .expect("held producer")
                            .value()
                            .child
                            .update(Err(Failure(9)));
                    }
                    assert!(matches!(
                        plane.as_mut().select(scope, work),
                        Selection::Idle
                    ));
                    assert!(Mixed::resume(plane.entry(&id)).is_continue());
                    assert!(Mixed::resume(plane.entry(&id)).is_break());
                    let item =
                        Tasks::ready(plane.as_mut().select(scope, work)).expect("resumed stream");
                    let outcome = Mixed::step(item, driver);
                    plane.try_wake(scope);
                    assert_eq!(outcome, (41, Poll::Ready(Continue(Err(Failure(9))))));
                    assert_eq!(state.polls.get(), 3);
                    assert!(plane.try_admit(owner, parent).is_err());
                    assert!(Mixed::resume(plane.entry(&id)).is_continue());
                    let item =
                        Tasks::ready(plane.as_mut().select(scope, work)).expect("stream EOF");
                    let outcome = Mixed::step(item, driver);
                    plane.try_wake(scope);
                    assert_eq!(outcome, (41, Poll::Ready(Break(Done::Stream))));
                    assert_eq!(state.polls.get(), 4);
                    assert_eq!(state.drops.get(), 1);
                    assert!(plane.try_admit(owner, parent).is_ok());

                    let current = plane
                        .try_admit(owner, parent)
                        .ok()
                        .expect("reused stream slot")
                        .insert((Mixed::stream(&fresh, false, 8), 42));
                    assert!(plane.entry(&id).is_none());
                    plane.entry(&current).expect("fresh stream").discard();
                    assert_eq!(fresh.polls.get(), 0);
                    assert_eq!(fresh.drops.get(), 1);
                });
            });
            assert_eq!(state.drops.get(), 1);
        })
        .expect("native lifecycle");
}

#[test]
fn retains_stream_owner() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let parent = RootWaker::from(root.target());
            let states = [State::default(), State::default()];
            let mut plane = pin!(Tasks::try_pool::<Mixed<'_, '_>, Domain, u8, 2>(2).expect("pool"));
            let owners = [0, 1].map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner")));
            region::Seed::scope(&mut plane, |seed, source| {
                let mut plane = Scope::new(source.as_mut(), seed.token());
                let work = turn.turn().app();
                Tracker::no_alloc(|| {
                    let [first, second] = [0, 1].map(|index| {
                        assert!(plane.as_ref().owners().register(owners[index]).is_ok());
                        let target = index as u8;
                        plane
                            .try_admit(owners[index], parent)
                            .ok()
                            .expect("owned stream admission")
                            .insert((Mixed::stream(&states[index], false, target), target))
                    });
                    let queue = plane.as_ref().owners();
                    let stale = Owner::from(Stamp::try_new(0, 1).expect("other generation"));
                    let error = queue.try_retire(stale).err().expect("stale before busy");
                    assert_eq!(error.cause(), RetireCause::Owner(OwnerCause::Stale));
                    assert!(
                        matches!(error, RetireError::Owner(OwnerError::Stale { owner, current })
                        if owner == stale && current == Some(owners[0].generation()))
                    );
                    let foreign = Owner::from(Stamp::try_new(2, 0).expect("outside lane"));
                    let error = queue.try_retire(foreign).err().expect("foreign owner");
                    assert_eq!(error.cause(), RetireCause::Owner(OwnerCause::Foreign));
                    assert!(
                        matches!(error, RetireError::Owner(OwnerError::Foreign { owner })
                        if owner == foreign)
                    );
                    for (index, owner) in owners.into_iter().enumerate() {
                        let selected = Tasks::ready(plane.as_mut().select(Exact(owner), work))
                            .expect("owned stream");
                        let target = index as u8;
                        assert_eq!(
                            Mixed::step(selected, driver),
                            (target, Poll::Ready(Continue(Ok(target))))
                        );
                        assert!(matches!(
                            plane.as_ref().owners().try_retire(owner),
                            Err(RetireError::Busy { owner: actual, tasks })
                                if actual == owner && tasks.get() == 1
                        ));
                    }
                    assert_eq!(
                        states[0].polls.get(),
                        1,
                        "other owner made progress while held"
                    );
                    assert!(Mixed::resume(plane.entry(&first)).is_continue());
                    assert!(matches!(
                        plane.as_mut().select(Exact(owners[1]), work),
                        Selection::Idle
                    ));
                    let selected = Tasks::ready(plane.as_mut().select(Exact(owners[0]), work))
                        .expect("resumed stream");
                    assert_eq!(
                        Mixed::step(selected, driver),
                        (0, Poll::Ready(Break(Done::Stream)))
                    );
                    assert_eq!(states[0].drops.get(), 1);
                    assert!(plane.as_ref().owners().try_retire(owners[0]).is_ok());
                    plane.entry(&second).expect("second stream").discard();
                    assert_eq!(states[1].polls.get(), 1);
                    assert_eq!(states[1].drops.get(), 1);
                    assert!(plane.as_ref().owners().try_retire(owners[1]).is_ok());
                });
            });
            assert_eq!([states[0].drops.get(), states[1].drops.get()], [1, 1]);
        })
        .expect("native lifecycle");
}
