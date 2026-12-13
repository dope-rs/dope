use common::wake::Ready;
use dope_core::driver::settings;
use o3::depot::queue::resident::{
    self, Reject,
    handoff::{Cancel, Grant},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::schedule::ready::{
    Readiness,
    wake::{Drain, queue},
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;

type Registry<'d> = queue::Queue<'d, resident::Fixed<1>, u32, usize>;

#[test]
fn fifo_cancel_and_alloc() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver_ref();
            let slots = [0, 1, 2].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let registry = Registry::try_new(driver, 3, resident::Fixed).expect("handoff registry");

            Tracker::no_alloc(|| {
                let mut grants = [const { queue::Grant::new() }; 3];
                for (grant, (_, address)) in grants.iter_mut().zip(&slots) {
                    grant
                        .try_register::<0>(&registry, address)
                        .expect("register");
                }
                let [first, second, third] = &mut grants;
                assert!(matches!(second.cancel(), Cancel::Wake));

                for (grant, value) in [(first, 41), (third, 42)] {
                    assert!(registry.offer::<0>(value) == queue::Offer::Woke);
                    assert!(grant.take_grant() == Grant::Ready(value));
                    assert!(matches!(grant.cancel(), Cancel::Empty));
                }
                assert!(registry.is_empty::<0>());
            });
            assert!(matches!(
                slots.each_ref().map(|(slot, _)| slot.take()),
                [Readiness::Ready, Readiness::Idle, Readiness::Ready]
            ));
            assert!(!driver.ready().has_ready());
            drop(registry);

            let [(old_slot, old), (busy, full), (new_slot, next)] = slots;
            let [original, dst] = [(); 2]
                .map(|()| Registry::try_new(driver, 1, resident::Fixed).expect("handoff registry"));
            let [mut wait, mut occupied] = [const { queue::Grant::new() }; 2];

            wait.try_register::<0>(&original, &old).expect("original");
            occupied.try_register::<0>(&dst, &full).expect("occupied");
            assert!(matches!(
                wait.try_register::<0>(&dst, &next),
                Err(Reject::Active { .. })
            ));
            assert!(matches!(original.offer::<0>(71), queue::Offer::Woke));
            assert!(wait.take_grant() == Grant::Ready(71));

            assert!(matches!(occupied.cancel(), Cancel::Wake));
            wait.try_register::<0>(&dst, &next).expect("released");
            assert!(matches!(dst.offer::<0>(72), queue::Offer::Woke));
            assert!(matches!(wait.cancel(), Cancel::Grant(72)));

            assert!(matches!(old_slot.take(), Readiness::Ready));
            assert!(matches!(busy.take(), Readiness::Idle));
            assert!(matches!(new_slot.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}

#[test]
fn drain_keeps_grants() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let (_, life, schedule) = core.split();
            let turn = schedule.begin();
            let driver = life.driver_ref();
            let [(slot_a, a), (slot_b, b)] =
                [0, 1].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let registry = Registry::try_new(driver, 2, resident::Fixed).expect("handoff registry");
            let [mut first, mut second] = [const { queue::Grant::new() }; 2];

            first.try_register::<0>(&registry, &a).expect("first");
            second.try_register::<0>(&registry, &b).expect("second");
            assert!(matches!(registry.offer::<0>(73), queue::Offer::Woke));
            registry.begin_drain();
            assert!(matches!(
                registry.offer::<0>(74),
                queue::Offer::Draining(74)
            ));
            let work = turn.turn().app();
            assert!(registry.drain_one(work) == Drain::Woke);
            assert!(registry.drain_one(work) == Drain::Empty);
            assert!(matches!(first.cancel(), Cancel::Grant(73)));
            assert!(matches!(second.cancel(), Cancel::Empty));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}
