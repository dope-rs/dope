use crate::lanes::{self, ask};
use dope_manifold::io;
use dope_test::play;

#[test]
fn dial() {
    ask::run::<lanes::Shop>(1, |t| {
        use crate::lanes::{LAW, salt};
        use dope::timer::Span;
        use dope_manifold::desk::{Miss, Outage};
        use dope_test::Clock;
        use libc::{ECONNREFUSED, ETIMEDOUT};
        use std::num::NonZeroI32;
        ask::read(t, lanes::CLIENT, b"1\n");
        t.net
            .at(lanes::USER)
            .fail(play::What::Connect, ECONNREFUSED);
        ask::pass(t, 0);
        assert_eq!(ask::send(t, lanes::CLIENT), b"503\n");
        let now = t.now;
        let law = Outage::new(now, salt().hash(&(0u32, 0u32, now.ns())) as u32);
        let pause = law.next(LAW, now).rest(now);
        assert_eq!(ask::read(t, lanes::CLIENT, b"2\n"), pause);
        t.now = Clock::end(now, pause);
        let limit = law.limit(LAW);
        // the refused dial can still bring the sweep forward
        assert!(ask::pass(t, 0) <= limit);
        assert!(t.net.at(lanes::USER).is_flying(play::What::Connect));
        let last = Span::ms(1);
        t.now = Clock::end(t.now, Span::ms(limit.get() - 1));
        assert_eq!(ask::pass(t, 0), last);
        assert!(t.net.at(lanes::USER).is_flying(play::What::Connect));
        t.now = Clock::end(t.now, last);
        ask::pass(t, 0);
        assert_eq!(t.net.log().last(), Some(&play::What::Reset));
        assert!(!t.net.at(lanes::USER).is_flying(play::What::Connect));
        ask::pass(t, 0);
        assert_eq!(ask::send(t, lanes::CLIENT), b"503\n");
        let [Miss::Refused(first), Miss::Refused(second)] = t.work.host.trace.errors[..] else {
            panic!("refuse once per dial")
        };
        assert_eq!(NonZeroI32::from(first).get(), ECONNREFUSED);
        assert_eq!(NonZeroI32::from(second).get(), ETIMEDOUT);
        let users = &mut t.work.host.users;
        let group = users.group(0).expect("group");
        group.aim(users, &[(&lanes::peer(2)).into()], None);
        assert_eq!(ask::read(t, lanes::CLIENT, b"3\n"), Span::ms(1000));
        assert!(t.net.at(lanes::USER).is_flying(play::What::Connect));
        group.aim(&mut t.work.host.users, &[(&lanes::peer(3)).into()], None);
        ask::pass(t, 0);
        assert_eq!(t.net.log().last(), Some(&play::What::Reset));
        assert!(!t.net.at(lanes::USER).is_flying(play::What::Connect));
        ask::pass(t, 0);
        ask::connect(t);
        assert_eq!(ask::send(t, lanes::USER), b"3\n");
        assert_eq!(t.work.host.trace.peers, [lanes::peer(3)]);
        ask::read(t, lanes::USER, b"y\n");
        assert_eq!(ask::send(t, lanes::CLIENT), b"= y\n");
        assert_eq!(t.work.host.trace.errors.len(), 2);
        group.aim(&mut t.work.host.users, &[], None);
        ask::pass(t, 0);
        assert_eq!(t.work.host.trace.ends, [io::Cause::Spare]);
    });
}

#[test]
fn spare() {
    ask::run::<lanes::Shop>(1, |t| {
        use crate::lanes::ask::start;
        start(t, b"0\n", b"0\n");
        ask::read(t, lanes::USER, b"first\n");
        assert_eq!(ask::send(t, lanes::CLIENT), b"= first\n");
        let host = &mut t.work.host;
        host.groups = 2;
        let other = host.users.group(1).expect("second group");
        other.aim(&mut host.users, &[(&lanes::peer(2)).into()], None);
        ask::read(t, lanes::CLIENT, b"1\n");
        assert_eq!(t.work.host.trace.ends, [io::Cause::Spare]);
        assert!(!t.net.at(lanes::USER).is_flying(play::What::Connect));
        ask::pass(t, 0);
        ask::connect(t);
        assert_eq!(ask::send(t, lanes::USER), b"1\n");
        ask::read(t, lanes::USER, b"second\n");
        assert_eq!(ask::send(t, lanes::CLIENT), b"= second\n");
    });
}
