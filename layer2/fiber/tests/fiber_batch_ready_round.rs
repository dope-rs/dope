use dope::{
    core::{driver::settings::Config, executor::session::PROPAGATE},
    manifold::timing::Throughput,
};
use dope_fiber::session::Drive as _;
use dope_fiber::task::wait::Slot;
use dope_test::harness::{Executor, scenario};

pub mod common;

use core::array;
use std::cell::Cell;

use dope_fiber::task::{batch::Join, batch::Pool, wait::Waiter};
use dope_test::alloc::Tracker;

use crate::common::schedule::batches::*;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
#[deny(unsafe_code)]
fn preserves_ready_round() {
    const WIDTH: usize = 512;
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            for first in [WIDTH / 2 - 1, WIDTH / 2] {
                let polls = [const { Cell::new(Some(0)) }; WIDTH];
                let ready = Cell::new(false);
                let wakes = Cell::new(Vec::with_capacity(WIDTH));
                let fibers: [FanIn<'_, '_, WIDTH>; WIDTH] = array::from_fn(|index| FanIn {
                    index,
                    first,
                    polls: &polls[index],
                    ready: &ready,
                    wakes: &wakes,
                });
                let outputs = Tracker::no_alloc(|| {
                    PROPAGATE
                        .run(session, (), scenario::TIMEOUT, |app| {
                            app.drive(
                                scenario::TIMEOUT,
                                dope_fiber::fiber!('_ => async move {
                                    let mut domain = Pool::<WIDTH>::acquire().await?;
                                    Join::from_array(&mut domain, fibers).await
                                }),
                            )
                        })
                        .expect("batch session failed")
                        .expect("batch drive failed")
                        .expect("batch construction failed")
                });
                assert!(outputs.eq(0..WIDTH));
                assert!(polls.iter().all(|polls| polls.get() == Some(2)));
            }
        })
        .expect("executor completion");
}

#[test]
#[deny(unsafe_code)]
fn preserves_parked_child() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let slot = Slot::new();
            let ready = Cell::new(false);
            let polls = [const { Cell::new(Some(0)) }; 2];
            let fibers = array::from_fn(|index| ParkedChild {
                follower: index == 0,
                slot: &slot,
                ready: &ready,
                polls: &polls[index],
                waiter: Waiter::new(),
            });

            let outputs = PROPAGATE.run(session, (), scenario::TIMEOUT, |app| {
                app.drive(
                    (),
                    dope_fiber::fiber!('_ => async move {
                        let mut domain = Pool::<2>::acquire().await?;
                        Join::from_array(&mut domain, fibers).await
                    }),
                )
            });
            let outputs = match outputs {
                Ok(outputs) => outputs,
                Err(error) => panic!("batch session failed {:?}", error.cause()),
            }
            .expect("batch drive failed")
            .expect("batch construction failed");
            assert!(
                outputs
                    .map(|item| item.map_err(|error| error.cause()).expect("waiter slot"))
                    .eq([0, 1])
            );
            assert_eq!(polls[0].get(), Some(2));
            assert_eq!(polls[1].get(), Some(1));
        })
        .expect("executor completion");
}
