use o3::depot::capacity::Count;
pub mod common;

use std::{num::NonZero, pin};

use common::{
    runtime::profile,
    storage::policies::owner::{Stamp, Tasks},
};
use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::ready::task::owner::{Capacity, Owner, Scope},
};
use dope::core::executor::task::{
    Ready,
    context::wake::RootWaker,
    storage::{
        fixed::schedule::{Storage, result::Selection},
        scope,
    },
};

#[test]
fn exact_moves_to_back() {
    dope_test::run(
        dope::core::driver::settings::Config::for_profile::<profile::Tasks>(),
        |(), _, core| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin_at(dope::core::driver::schedule::clock::Sample::new(
                std::time::Instant::now(),
            ));
            let driver = context.context();
            let view = driver.driver_ref();
            let root = view
                .ready()
                .make_slot(
                    view.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let plane = Storage::<'_, Ready<()>, (), u8, Tasks>::try_owned(
                Count::new(4),
                Capacity::new(NonZero::new(3).expect("owner count")),
            )
            .expect("owner queue");
            let mut plane = pin::pin!(plane);
            let owners =
                [0, 1, 2].map(|lane| Owner::from(Stamp::try_new(lane, 0).expect("owner identity")));
            o3::base::cell::region::Token::scope_pinned(plane.as_mut(), |token, source| {
                let mut plane = scope::Scope::new(source, token);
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
                    let _ = common::storage::policies::poll(entry, &mut *driver);
                }
            });
        },
    );
}
