use std::time::Duration;

use dope_core::driver::schedule::clock;
use o3::base::time::Positive;

#[test]
fn duration_overflow() {
    clock::Scope::run(|scope| {
        let now = scope.now();
        let seconds = Positive::from_secs::<{ u64::MAX }>();
        let retained: Positive = now.try_add(seconds).err().expect("positive").duration();
        assert_eq!(retained, seconds);
        let duration = Duration::MAX;
        assert_eq!(
            now.try_add(duration).err().expect("overflow").duration(),
            duration
        );
        let last = now.clamp_add(duration);
        assert!(last > now);
        let step = Duration::from_nanos(1);
        assert!(last.into_raw().checked_add(step).is_none());
        assert_eq!(last.clamp_add(step), last);
        let offset = last.try_left(now).expect("future deadline");
        assert_eq!(now.try_add(offset), Ok(last));
        assert!(now.try_add(Duration::ZERO).is_ok_and(|due| due == now));
    });
}
