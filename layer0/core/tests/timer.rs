use dope::timer;
use std::time;

const DAY: u64 = 86_400_000;
const TURN: u64 = 1 << 32;
const UP: [u64; 10] = [
    0,
    5,
    30 * DAY,
    TURN / 2 - 1,
    TURN / 2,
    TURN - 12,
    TURN - 1,
    TURN,
    3 * TURN + 7,
    3 * 365 * DAY,
];

const fn at(ms: u64) -> timer::Tick {
    timer::Tick::new(ms * 1_000_000 + 999_999)
}

#[test]
fn ends() {
    for up in UP {
        let due = at(up).after(timer::Span::ms(10));
        assert!(
            !due.is_past(at(up + 10)),
            "{up}: before ten whole milliseconds"
        );
        assert_eq!(due.rest(at(up)), timer::Span::ms(11));
        assert_eq!(due.rest(at(up + 11)), timer::Span::ZERO);
        for later in [11, 1_000_000, TURN / 2 + 12, TURN - 1, TURN + 11, 5 * TURN] {
            assert!(due.is_past(at(up + later)), "{up} and {later} after it");
        }
        assert!(timer::Due::PAST.is_past(at(up)) && !timer::Due::NONE.is_past(at(up)));
        let far = at(up).after(timer::Span::ms(60 * DAY));
        assert!(!far.is_past(at(up + 60 * DAY)) && far.is_past(at(up + 60 * DAY + 1)));
        assert_eq!(far.rest(at(up + DAY)), timer::Span::ms(59 * DAY + 1));
    }
}

#[test]
fn order() {
    let now = at(3);
    assert_eq!(timer::Due::NONE.rest(now), timer::Span::NEVER);
    assert!(now.after(timer::Span::NEVER).is_none());
    let (near, far) = (now.after(timer::Span::ms(1)), now.after(timer::Span::ms(9)));
    assert_eq!((near.min(far), far.min(near)), (near, near));
    assert_eq!(
        (far.min(timer::Due::NONE), timer::Due::NONE.or(far)),
        (far, far)
    );
    assert_eq!(
        (timer::Due::PAST.min(near), near.or(far)),
        (timer::Due::PAST, near)
    );
}

#[test]
fn moments() {
    for up in UP {
        assert_eq!(at(up + 9).since(at(up)), timer::Span::ms(9));
        assert_eq!(at(up).since(at(up + 9)), timer::Span::ZERO);
        assert_eq!(at(up + 60 * DAY).since(at(up)), timer::Span::ms(60 * DAY));
        assert_eq!(at(up) + time::Duration::from_millis(9), at(up + 9));
        assert_eq!(at(up).ns(), up * 1_000_000 + 999_999);
    }
    assert_eq!(
        timer::Tick::new(3_000_000).since(timer::Tick::new(1_000_001)),
        timer::Span::ms(1)
    );
    assert_eq!(
        timer::Tick::new(3_000_001).since(timer::Tick::new(1_000_001)),
        timer::Span::ms(2)
    );
    let last = at(3) + time::Duration::MAX;
    assert!(last > at(1 << 43) && last + time::Duration::MAX == last);
}

#[test]
fn duration() {
    for (secs, nanos, to) in [
        (0, 0, timer::Span::ZERO),
        (0, 1, timer::Span::ms(1)),
        (0, 1_000_000, timer::Span::ms(1)),
        (0, 1_000_001, timer::Span::ms(2)),
        (1, 999_999_999, timer::Span::ms(2_000)),
        (30, 0, timer::Span::ms(30_000)),
        (90 * 86_400, 0, timer::Span::ms(90 * DAY)),
        (1 << 40, 0, timer::Span::ms(1_000 << 40)),
        (u64::MAX, 999_999_999, timer::Span::NEVER),
    ] {
        let from = time::Duration::new(secs, nanos);
        assert_eq!(timer::Span::from(from), to, "{from:?}");
    }
}
