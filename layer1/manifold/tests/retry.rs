use dope::timer;
use dope_manifold::desk;

const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(200), timer::Span::ms(5_000));

#[test]
fn law() {
    for (random, ms, wait) in [
        (0, 0, 100),
        (0, 1_000, 250),
        (0, 20_000, 2_500),
        (u32::MAX, 20_000, 4_999),
        (0, 1 << 33, 2_500),
    ] {
        let lost = desk::Outage::new(dope_test::Clock::tick(0), random);
        let begun = dope_test::Clock::tick(ms);
        assert_eq!(lost.next(RETRY, begun).rest(begun).get() - 1, wait);
    }
}

#[test]
fn limit() {
    for (random, ms) in [(0, 2_500), (u32::MAX, 4_999)] {
        let lost = desk::Outage::new(dope_test::Clock::tick(0), random);
        assert_eq!(lost.limit(RETRY), timer::Span::ms(ms));
    }
}

#[test]
fn heals() {
    assert!(!RETRY.is_healed(dope_test::Clock::tick(0), dope_test::Clock::tick(4_999)));
    assert!(RETRY.is_healed(dope_test::Clock::tick(0), dope_test::Clock::tick(5_000)));
}

#[test]
fn drift() {
    use dope::random::{Domain, Salt, Seed};
    let salt = Salt::from_seed(&Seed::from_bytes([0; 16]), Domain::new(*b"retrying", 0));
    let mut times = [0_u64; 384];
    for (id, ms) in times.iter_mut().enumerate() {
        let lost = desk::Outage::new(dope_test::Clock::tick(0), salt.hash(&id) as u32);
        while *ms < 30_000 {
            let begun = dope_test::Clock::tick(*ms);
            *ms += lost.next(RETRY, begun).rest(begun).get();
        }
        assert!(*ms <= 35_000);
    }
    times.sort_unstable();
    for group in times.windows(61) {
        assert!(group[60] - group[0] >= 100);
    }
}
