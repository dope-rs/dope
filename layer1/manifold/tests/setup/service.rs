use std::time::Duration;

use dope_manifold::service::health;

#[test]
fn rejects_backoff() {
    let maximum = Duration::from_secs(1);
    let base = Duration::from_secs(2);
    for (base, error) in [
        (Duration::ZERO, health::Error::Base),
        (base, health::Error::Order { base, maximum }),
    ] {
        assert_eq!(health::Plan::new(base, maximum), Err(error));
    }
}

#[test]
fn retry_limits() {
    let maximum = Duration::from_secs(6);
    let plan = health::Plan::new(Duration::from_nanos(1), maximum).expect("plan");
    let mut refresh = health::Failures::<16>::ZERO;
    let mut member = health::Failures::<32>::ZERO;
    for step in 0..32 {
        assert_eq!(member.delay(&plan), Duration::from_nanos(1 << step));
        assert_eq!(
            refresh.delay(&plan),
            Duration::from_nanos(1 << step.min(16))
        );
    }
    assert_eq!(member.delay(&plan), maximum);
    assert_eq!(member.delay(&plan), maximum);
}
