use dope_core::driver::settings::Config;
use dope_test::{alloc::Tracker, harness::Executor, setup::profile};
use o3::buffer::{
    self,
    resident::{self, staging},
    storage::Owned,
    write::{Sink as _, consume::Consume as _},
};
use o3::mem::slot;
use std::mem::MaybeUninit;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn layout() {
    Executor((), Config::for_profile::<profile::Datagram<2, 64>>())
        .try_clean(|_, domain: &mut resident::Domain, seed| {
            let budget = Tracker::no_alloc(|| domain.try_budget(64, seed))
                .expect("the snapshot driver must reserve 64 resident bytes")
                .any();
            let plan = staging::Plan::new(1, 32).expect("receive capacity");
            let layout = staging::Layout::new(1, plan, 0, 0).expect("receive layout");
            let pool = staging::Pool::<()>::try_new(budget, layout).expect("receive pool");
            let mut owner = staging::Buf::try_from(&pool).expect("receive owner");
            owner.write_slice(b"abcdef").expect("receive payload");

            Tracker::no_alloc(|| {
                assert_eq!(owner.as_ref(), b"abcdef");
                assert_eq!(owner.consume_max(2), 2);
                assert_eq!(owner.remaining(), 4);
            });

            let before = budget.resident();
            let mut held = MaybeUninit::<Owned<resident::Budget<'_>>>::uninit();
            let (result, count) = Tracker::count(|| {
                let view = buffer::View::new(&owner)
                    .try_get(1..3)
                    .expect("the snapshot range lies within the live source");
                Owned::try_slice(budget, view.as_slice(), slot::Vacant::new(&mut held))
            });
            let held = result.expect("the snapshot copy must fit the resident budget");
            assert_eq!(count, 1);
            assert_eq!(budget.resident(), before + 2);
            assert_eq!(owner.remaining(), 4);
            assert_eq!(owner.as_ref(), b"cdef");
            Tracker::no_alloc(move || assert_eq!(held.as_ref(), b"de"));
            assert_eq!(budget.resident(), before);

            assert_eq!(owner.consume_max(usize::MAX), 4);
            assert_eq!(owner.remaining(), 0);
        })
        .expect("native retirement");
}
