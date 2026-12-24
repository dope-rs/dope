use crate::{common, turn};
use dope_manifold::{io, post};
use dope_test::play;

struct Mixed;

impl turn::Mail for Mixed {
    fn write<'d, M: post::Post<'d>>(
        &self,
        host: &mut common::Log,
        mail: &mut M,
    ) -> common::Sent<'d, M> {
        if host.turns == 0 {
            for i in 0..4 {
                for port in [1, 2] {
                    mail.pour(common::peer(port), &[i; 4])?;
                }
            }
            mail.pour(common::peer(1), &[4; 2])?;
            mail.pour(common::peer(1), &[5; 4])?;
        } else {
            assert_eq!(mail.left(), Self::BLANKS);
            mail.pour(common::peer(1), b"one")?;
            mail.pour(common::peer(1), b"two")?;
        }
        Ok(())
    }
}

#[test]
fn mixed() {
    common::mail(Mixed, 16, |t| {
        t.work.bell.wake(0).wake();
        t.pass();
        for (port, order) in [(1, &[0, 1, 2, 3, 4][..]), (2, &[0, 1, 2, 3]), (1, &[5])] {
            use libc::EIO;
            let group = t.net.mail(1).batch(0, (port == 2).then_some(EIO));
            assert_eq!(group.to, common::peer(port));
            assert_eq!(group.packets.len(), order.len());
            for ((_, bytes), &i) in group.packets.iter().zip(order) {
                assert_eq!(bytes, &[i; 4][..if i == 4 { 2 } else { 4 }]);
            }
        }
        t.work.bell.wake(0).wake();
        t.pass();
        assert!(t.work.host.back.is_empty());
        for expected in [b"one", b"two"] {
            let group = t.net.mail(1).batch(0, None);
            assert_eq!(group.packets.len(), 1);
            assert_eq!(group.packets[0].1, expected);
        }
    });
}

struct Sizes;

impl turn::Mail for Sizes {
    const TX: usize = 8;

    fn write<'d, M: post::Post<'d>>(
        &self,
        host: &mut common::Log,
        mail: &mut M,
    ) -> common::Sent<'d, M> {
        if host.turns == 0 {
            for i in 0..66 {
                mail.split(common::peer(1)).1.put(&[i; 8])?;
            }
            assert_eq!(mail.blank().err().expect("empty").why(), io::Why::Room);
        }
        Ok(())
    }
}

#[test]
fn sizes() {
    common::mail(Sizes, 16, |t| {
        t.work.bell.wake(0).wake();
        t.pass();
        for count in [64, 2] {
            let group = t.net.mail(1).batch(0, None);
            assert_eq!(group.parts, 1);
            assert_eq!(group.packets.len(), count);
        }
        t.pass();
    });
}

struct Rights<const EXTRA: bool>;

impl<const EXTRA: bool> turn::Mail for Rights<EXTRA> {
    fn read<'d>(
        &self,
        seen: &mut Vec<usize>,
        _: &mut post::Packet<'_, 'd>,
        mail: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        if EXTRA {
            let put = mail.split(common::peer(2)).1.put(b"more");
            seen.push(usize::from(put.is_ok()));
            assert!(put.is_err_and(|e| e.why() == io::Why::Room));
        }
        Some(0)
    }

    fn write<'d, M: post::Post<'d>>(
        &self,
        host: &mut common::Log,
        mail: &mut M,
    ) -> common::Sent<'d, M> {
        let n = host.turns;
        if !EXTRA && n > 0 {
            let a = mail.right()?;
            let _b = mail.right()?;
            let _c = mail.right()?;
            assert_eq!(mail.right().err().expect("three").why(), io::Why::Room);
            let mut space = mail.split(common::peer(1)).1;
            assert_eq!(space.left(), 0);
            assert!(space.put(b"x").is_err_and(|e| e.why() == io::Why::Room));
            mail.back(a);
            let _d = mail.right()?;
            host.seen.push(n);
        }
        Ok(())
    }
}

#[test]
fn rights() {
    common::mail(Rights::<false>, 3, |t| {
        t.net.mail(1).packet(Some(common::peer(1)), b"one");
        t.pass();
        assert_eq!(t.net.mail(1).batch(0, None).packets[0].1, b"one");
        t.work.bell.wake(0).wake();
        t.pass();
        assert_eq!(t.work.host.seen, [1]);
    });
}

#[test]
fn both() {
    common::mail(Rights::<true>, 1, |t| {
        t.net.mail(1).packet(Some(common::peer(1)), b"one");
        t.pass();
        let group = t.net.mail(1).batch(0, None);
        assert_eq!(group.to, common::peer(1));
        assert_eq!(group.packets[0].1, b"one");
        assert_eq!(t.work.host.seen, [0]);
    });
}

/// pours one packet, then sends another if there is a right for it
struct Mixes<const REPLY: bool>;

fn mix<'d, M: post::Post<'d>>(mail: &mut M) -> common::Sent<'d, M> {
    let mut page = mail.blank()?;
    page.push(b"sent").expect("page");
    mail.pour(common::peer(1), b"poured")?;
    let Ok(right) = mail.right() else {
        mail.free(page);
        return Ok(());
    };
    let way = post::Way {
        to: common::peer(2),
        flow: 0,
    };
    let held = mail.send(right, page, way);
    mail.drop(held);
    Ok(())
}

impl<const REPLY: bool> turn::Mail for Mixes<REPLY> {
    fn read<'d>(
        &self,
        _: &mut Vec<usize>,
        _: &mut post::Packet<'_, 'd>,
        mail: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        assert!(mix(mail).is_ok());
        Some(0)
    }

    fn write<'d, M: post::Post<'d>>(
        &self,
        _: &mut common::Log,
        mail: &mut M,
    ) -> common::Sent<'d, M> {
        if REPLY { Ok(()) } else { mix(mail) }
    }
}

/// what goes out with so many sends, one group for each
fn mixes<const REPLY: bool>(sends: u8, want: &[&[u8]]) {
    common::mail(Mixes::<REPLY>, sends, |t| {
        if REPLY {
            t.net.mail(1).packet(Some(common::peer(3)), b"reply");
        } else {
            t.work.bell.wake(0).wake();
        }
        t.pass();
        for bytes in want {
            assert_eq!(t.net.mail(1).batch(0, None).packets[0].1, *bytes);
        }
        assert!(!t.net.at(1).is_flying(play::What::Packets));
    });
}

/// a poured packet takes a send before a right does
#[test]
fn poured() {
    mixes::<false>(1, &[b"poured"]);
    mixes::<false>(2, &[b"poured", b"sent"]);
}

/// the same in front of a reply, which has a send of its own
#[test]
fn reply() {
    mixes::<true>(2, &[b"poured", b"reply"]);
    mixes::<true>(3, &[b"poured", b"sent", b"reply"]);
}

struct Apart;

impl turn::Mail for Apart {
    fn write<'d, M: post::Post<'d>>(
        &self,
        _: &mut common::Log,
        mail: &mut M,
    ) -> common::Sent<'d, M> {
        for (byte, port) in (0..).zip([1, 1, 2, 1, 3, 2]) {
            let right = mail.right()?;
            let mut page = mail.blank()?;
            page.push(&[byte; 3]).expect("page");
            let way = post::Way {
                to: common::peer(port),
                flow: 0,
            };
            let held = mail.send(right, page, way);
            mail.drop(held);
        }
        Ok(())
    }
}

/// a courier that only takes rights, as QUIC does: its packets keep their order
#[test]
fn order() {
    let all: &[(u16, &[u8])] = &[(1, &[0, 1, 3]), (2, &[2, 5]), (3, &[4])];
    for (sends, want) in [
        (16, all),
        (2, &[(1, &[0, 1]), (2, &[2])]),
        (1, &[(1, &[0])]),
    ] {
        common::mail(Apart, sends, |t| {
            t.work.bell.wake(0).wake();
            t.pass();
            for &(port, order) in want {
                let group = t.net.mail(1).batch(0, None);
                assert_eq!(group.to, common::peer(port));
                let bytes: Vec<_> = group.packets.iter().map(|packet| packet.1[0]).collect();
                assert_eq!(bytes, order);
            }
            assert!(!t.net.at(1).is_flying(play::What::Packets));
        });
    }
}
