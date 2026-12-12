use dope::core::driver::schedule::clock::Sample;
use dope_test::{fibers::Harness, harness::Executor};
use o3::{base::cell::region, depot::capacity::Count};
pub mod common;

use std::{num::NonZero, pin, time::Instant};

use common::{
    runtime::profile,
    storage::policies::{
        self,
        owner::{Stamp, Tasks},
    },
};
use dope::core::driver::{
    schedule::ready::task::owner::{Capacity, Owner, Scope},
    settings::Config,
};
use dope::core::executor::task::{
    Ready,
    context::wake::RootWaker,
    storage::{
        self,
        fixed::schedule::{Pool, result::Selection},
    },
};

#[test]
fn exact_moves_to_back() {
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin_at(Sample::new(Instant::now()));
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let plane = Pool::<'_, Ready<()>, (), u8, Tasks>::try_owned(
                Count::new(4),
                Capacity::new(NonZero::new(3).expect("owner count")),
            )
            .expect("owner queue");
            let mut plane = pin::pin!(plane);
            let owners =
                [0, 1, 2].map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner identity")));
            region::Seed::scope(&mut plane, |seed, source| {
                let token = seed.token();
                let source = source.as_mut();
                let mut plane = storage::Scope::new(source, token);
                for owner in owners {
                    plane
                        .as_ref()
                        .owners()
                        .register(owner)
                        .map_err(|error| error.cause())
                        .expect("owner registration");
                }
                for lane in [0, 1, 2, 1] {
                    let _id = plane
                        .try_admit(owners[lane], RootWaker::from(root.target()))
                        .ok()
                        .expect("task admission")
                        .insert((Ready::new(()), lane as u8));
                }
                for (scope, target) in [
                    (Scope::Exact(owners[1]), 1),
                    (Scope::Any, 0),
                    (Scope::Any, 2),
                    (Scope::Any, 1),
                ] {
                    let item = match plane.as_mut().select(scope, turn.turn().app()) {
                        Selection::Ready(item) => Some(item),
                        _ => None,
                    }
                    .expect("ready task");
                    let mut entry = item;
                    assert_eq!(entry.target(), target);
                    let _ = policies::poll(entry, &mut *driver);
                }
            });
        })
        .expect("native lifecycle");
}
