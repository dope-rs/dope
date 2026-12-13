use std::time::{Duration, Instant, UNIX_EPOCH};

use dope_core::{dope_sys::engine::Inputs as _, driver::Seed};
use dope_runtime::civil::Source as _;
use dope_test::dst::{Error, Worker, World};
use o3::base::time::{Offset, Shift, Unix};

#[test]
fn replays_worker_seeds() {
    let origin = Instant::now();
    let world = World::new(3, origin);
    let first = world.lane(Worker::First);
    let start = Seed::try_acquire(first).expect("first seed");
    let next = Seed::try_acquire(first).expect("next seed");
    let second = Seed::try_acquire(world.lane(Worker::Second)).expect("second worker");
    assert_eq!(
        start.as_ref().map(u64::from_le),
        [0x95df_d5e5_acf2_4e22, 0xf00a_3ed9_c8a2_bda5]
    );
    assert_ne!(start.as_ref(), next.as_ref());
    assert_ne!(start.as_ref(), second.as_ref());

    let replay = World::new(3, origin);
    for (worker, expected) in [
        (Worker::Second, second),
        (Worker::First, start),
        (Worker::First, next),
    ] {
        let seed = Seed::try_acquire(replay.lane(worker)).expect("replay");
        assert_eq!(seed.as_ref(), expected.as_ref());
    }
}

#[test]
fn advances_both_clocks() {
    let origin = Instant::now();
    let world = World::new(3, origin);
    let first = world.lane(Worker::First);
    let second = world.lane(Worker::Second);
    let delta = Duration::from_nanos(1_000_000_003);
    world.try_advance(delta).expect("advance");
    let at = Unix::new(1_700_000_001_000_000_003);
    assert_eq!(first.read(), Ok(at));
    assert_eq!(second.now(), origin + delta);
    assert_eq!(first.civil(), UNIX_EPOCH + Duration::from_nanos(at.ticks()));
    let duration = Duration::from_nanos(u64::MAX);
    assert_eq!(
        world.try_advance(duration),
        Err(Error::Civil(Shift::Range(Offset { at, duration })))
    );
    assert_eq!(second.sample(), Ok((at, origin + delta)));
}
