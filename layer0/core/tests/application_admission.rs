use std::{cell::Cell, time::Duration};

use dope_core::{
    driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule::{self, LIMIT, app::step},
        settings,
    },
    executor::session::PROPAGATE,
};
use dope_test::harness::Executor;
use dope_test::setup::profile;
use o3::base::num::Epoch;

pub mod common;

use common::wake::Manual;

#[test]
fn is_atomic() {
    Executor(
        (),
        settings::Config::for_profile::<profile::Datagram<2, 8>>(),
    )
    .try_clean(|core, _: &mut (), _| {
        {
            let (_, _, schedule) = core.split();
            {
                let active = schedule.begin();
                let work = active.turn().app();
                let lease = work.lease().expect("application lease");
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                drop(lease);
                assert_eq!(work.remaining(), schedule::LIMIT);

                for _ in 0..schedule::LIMIT {
                    let lease = work.lease().expect("application lease");
                    let direct = step::Receipt::direct(lease.commit());
                    assert!((direct.settle(step::Flow::Batch)) == (step::Flow::Batch));
                }
                assert_eq!(work.remaining(), 0);
                assert!(work.permit().is_none());
                assert!(work.lease().is_none());
            }

            {
                let active = schedule.begin();
                let work = active.turn().app();
                assert_eq!(work.remaining(), schedule::LIMIT);

                let permit = work.permit().expect("application permit");
                let receipt = step::Receipt::direct(permit);
                let yielded = receipt.settle(step::Flow::Yield);
                assert!((yielded) == (step::Flow::Yield));
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
            }
        };
    })
    .expect("native retirement");
}

#[test]
fn installed_grant() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver().driver_ref();
            for (id, expected) in [(0, (LIMIT, 0)), (1, (1, LIMIT))] {
                let owner = Manual::<true> {
                    id,
                    credits: Cell::default(),
                };
                PROPAGATE
                    .run(core, owner, (), |app| {
                        let target = driver
                            .targets::<KeyTag<0>>()
                            .bind(SlotIndex::try_from(id).expect("slot"), Epoch::INITIAL)
                            .dispatch();
                        let ready = driver.ready().make_slot(target).expect("activation");
                        ready.activate();
                        let mut turn = app.turn(()).expect("activated");
                        assert!(turn.step().is_none());
                        turn.wait((), Duration::ZERO).expect("refused");
                        assert_eq!(app.inspect().credits.get(), expected);

                        let mut turn = app.turn(()).expect("fresh grant");
                        let (view, _step) = turn.step().expect("admitted");
                        assert_eq!(*view, id);
                        assert!(turn.step().is_none());
                        turn.finish().expect("spent");
                        assert_eq!(app.inspect().credits.get(), (LIMIT - 1, LIMIT - 1));

                        app.turn(()).expect("next turn").finish().expect("unused");
                        assert_eq!(app.inspect().credits.get(), (LIMIT, LIMIT));
                    })
                    .expect("release owner");
            }
            let owner = Manual::<false> {
                id: 2,
                credits: Cell::default(),
            };
            PROPAGATE
                .run(core, owner, (), |app| {
                    let mut turn = app.turn(()).expect("no sweep");
                    let (view, _step) = turn.step().expect("nonparking grant");
                    assert_eq!(*view, 2);
                    turn.finish().expect("finished");
                })
                .expect("release nonparking owner");
        })
        .expect("native retirement");
}
