use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{settings, storage};
use dope_test::alloc::Tracker;
use o3::buffer::{
    self,
    resident::{self, staging},
    storage::Owned,
    write::{Sink as _, consume::Consume as _},
};
use std::mem::MaybeUninit;

use crate::common::rt::profile;

#[test]
fn layout() {
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::for_profile::<profile::Datagram<2, 64>>()
            .with_domains(settings::Domain::ONE),
        (),
        (),
        &mut reports,
        |_, _, core| {
            let ctx = core.driver();
            let (budget, alloc) =
                Tracker::usage(|| ctx.storage().budget(storage::Resident::bytes(64)));
            let budget = (budget).expect("the snapshot driver must reserve 64 resident bytes");
            assert_eq!(alloc, (0, 0));
            let plan = staging::Plan::new(1, 32);
            let layout = (plan.and_then(|plan| staging::Layout::new(1, plan, 0, 0)))
                .expect("the receive layout must fit");
            let pool = (staging::Pool::try_new(&budget, layout))
                .expect("the driver budget must admit its receive pool");
            let mut owner =
                (staging::Buf::try_from(&pool)).expect("the receive pool must retain its buffer");
            assert!(owner.write_slice(b"abcdef").is_ok());

            let state = {
                let (left, alloc) = Tracker::usage(|| {
                    assert_eq!(owner.as_ref(), b"abcdef");
                    assert_eq!(owner.consume_max(2), 2);
                    owner.remaining()
                });
                assert_eq!(alloc, (0, 0));
                assert_eq!(left, 4);
                let before = budget.resident();
                let mut held = MaybeUninit::<Owned<resident::Budget<'_>>>::uninit();
                let (result, alloc) = Tracker::usage(|| {
                    let view = buffer::View::new(&owner)
                        .try_get(1..3)
                        .expect("the snapshot range lies within the live source");
                    Owned::try_slice(&budget, view.as_slice(), &mut held)
                });
                result.expect("the snapshot copy must fit the resident budget");
                // SAFETY: successful initialization wrote the complete owner once.
                let held = unsafe { held.assume_init() };
                assert_eq!(alloc.0, 1);
                assert_eq!(held.as_ref(), b"de");
                assert_eq!(budget.resident(), before + 2);
                (held, before)
            };

            let (held, before) = state;
            assert_eq!(owner.remaining(), 4);
            assert_eq!(owner.as_ref(), b"cdef");
            assert_eq!(
                Tracker::during(move || assert_eq!(held.as_ref(), b"de")),
                (0, 0)
            );
            assert_eq!(budget.resident(), before);

            assert_eq!(owner.consume_max(usize::MAX), 4);
            assert_eq!(owner.remaining(), 0);
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
