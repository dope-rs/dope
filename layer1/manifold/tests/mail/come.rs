use crate::{common, turn};
use dope_manifold::post;
use dope_test::play;

struct Forward<const HEAD: bool>;

impl<const HEAD: bool> turn::Mail for Forward<HEAD> {
    fn read<'d>(
        &self,
        seen: &mut Vec<usize>,
        packet: &mut post::Packet<'_, 'd>,
        _: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        seen.push(packet.bytes().as_ptr().addr());
        if HEAD {
            use dope::queue::Full;
            packet.skip(1);
            packet.lead(&[7; 44]).expect("reserved head");
            assert_eq!(packet.lead(&[0; 2]), Err(Full));
        }
        Some(0)
    }
}

fn relay<const HEAD: bool>(sends: u8, groups: &[usize]) {
    common::mail(Forward::<HEAD>, sends, |t| {
        let ports = [1, 1, 1, 2, 3];
        use std::array::from_fn;
        let pages = from_fn::<_, 5, _>(|i| {
            t.net
                .mail(1)
                .packet(Some(common::peer(ports[i])), &[i as u8; 5])
        });
        t.pass();
        let mut got = [0; 5];
        for &size in groups {
            let group = t.net.mail(1).batch(0, None);
            assert_eq!(group.packets.len(), size);
            for (at, data) in group.packets {
                let i = *data.last().expect("bytes") as usize;
                assert_eq!(group.to, common::peer(ports[i]));
                if HEAD {
                    assert_eq!(at + 43, pages[i]);
                    assert_eq!(&data[..44], &[7; 44]);
                    assert_eq!(&data[44..], &[i as u8; 4]);
                } else {
                    assert_eq!(at, pages[i]);
                    assert_eq!(data, [i as u8; 5]);
                }
                got[i] += 1;
            }
            t.pass();
        }
        assert_eq!(got, [1; 5]);
        assert_eq!(t.work.host.seen, pages);
        for _ in 0..64 {
            t.net.mail(1).packet(None, b"");
        }
        t.pass();
        assert_eq!(t.net.count(), 1);
    });
}

#[test]
fn forward() {
    relay::<false>(16, &[3, 1, 1]);
}

#[test]
fn pressure() {
    relay::<false>(1, &[1; 5]);
}

#[test]
fn headroom() {
    relay::<true>(16, &[3, 1, 1]);
}

struct Drain;

impl turn::Mail for Drain {
    fn read<'d>(
        &self,
        _: &mut Vec<usize>,
        packet: &mut post::Packet<'_, 'd>,
        _: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        let id = packet.bytes()[0];
        packet.skip(if id % 16 == 15 { usize::MAX } else { 1 });
        packet.lead(&[id]).expect("replace id");
        Some(0)
    }
}

#[test]
fn drain() {
    common::mail(Drain, 16, |t| {
        for round in 0..64 {
            for id in 0..64 {
                t.net.mail(1).packet(Some(common::peer(1)), &[id, round]);
            }
            t.net.at(1).fail(play::What::Listen, libc::ENOBUFS);
            t.pass();
            assert!(!t.net.at(1).is_flying(play::What::Listen));
            for base in [0, 16, 32, 48] {
                let group = t.net.mail(1).batch(0, None);
                assert_eq!(group.packets.len(), 16);
                for (id, (_, bytes)) in (base..).zip(group.packets) {
                    assert_eq!(bytes, [id, round][..if id % 16 == 15 { 1 } else { 2 }]);
                }
            }
            t.pass();
            assert!(t.net.at(1).is_flying(play::What::Listen));
        }
    });
}

pub(super) struct Echo<const TX: usize>;

impl<const TX: usize> turn::Mail for Echo<TX> {
    const TX: usize = TX;

    fn read<'d>(
        &self,
        seen: &mut Vec<usize>,
        packet: &mut post::Packet<'_, 'd>,
        mail: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        let to = packet.from;
        let bytes = packet.bytes();
        seen.push(bytes.len());
        let put = mail.space(to).put(bytes);
        assert_eq!(put.is_ok(), bytes.len() <= TX);
        None
    }
}

#[test]
fn never() {
    common::mail(Echo::<8>, 16, |t| {
        let sizes = [8, 9, 8, 8, 8];
        let mail = t.net.mail(1);
        for (i, n) in sizes.into_iter().enumerate() {
            mail.packet(Some(common::peer(1)), &[i as u8; 9][..n]);
        }
        t.pass();
        assert_eq!(t.work.host.seen, sizes);
        let mut sent = Vec::new();
        while t.net.at(1).is_flying(play::What::Packets) {
            for (_, bytes) in t.net.mail(1).batch(0, None).packets {
                sent.push(bytes[0]);
            }
        }
        assert_eq!(sent, [0, 2, 3, 4]);
    });
}

#[test]
fn cut() {
    common::mail(Echo::<1400>, 16, |t| {
        use dope::timer::Span;
        use dope_test::Told;
        use libc::EINVAL;
        for _ in 0..33 {
            let mail = t.net.mail(1);
            mail.packet(Some(common::peer(1)), &[0; 1401]);
            mail.packet(None, b"unknown");
            t.pass();
        }
        t.net.at(1).fail(play::What::Listen, libc::ENOBUFS);
        t.pass();
        assert!(t.net.at(1).is_flying(play::What::Listen));
        t.net.at(1).fail(play::What::Listen, EINVAL);
        t.work.bell.wake(0).wake();
        assert_eq!(t.pass(), Span::ms(10));
        assert!(!t.net.at(1).is_flying(play::What::Listen));
        assert!(t.work.host.seen.is_empty());
        let said = Told::said();
        let deaf = "warn UDP: nothing can be received: ";
        assert!(
            matches!(&said[..], [one] if one.starts_with(deaf)),
            "{said:?}"
        );
        t.time(10);
        t.pass();
        t.net.at(1).fail(play::What::Listen, EINVAL);
        t.work.bell.wake(0).wake();
        t.pass();
        t.time(20);
        t.pass();
        assert!(t.net.at(1).is_flying(play::What::Listen));
        assert_eq!(Told::said(), [""; 0], "one outage, one line");
        t.time(30);
        t.pass();
        assert_eq!(Told::said(), ["info UDP: receiving again"]);
        t.pass();
        assert_eq!(Told::said(), [""; 0]);
    });
}
