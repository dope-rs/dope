use crate::common;
use dope::{queue, timer};
use dope_manifold::{io, post};

pub(super) trait Mail {
    const TX: usize = 1400;
    const BLANKS: u32 = 66;
    const RETRY: bool = false;
    const REST: timer::Span = timer::Span::NEVER;
    /// what a turn that finds no room answers, `Room` behind these
    const STEPS: &[io::Step] = &[];

    fn read<'d>(
        &self,
        _: &mut Vec<usize>,
        _: &mut post::Packet<'_, 'd>,
        _: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        panic!("unexpected packet")
    }

    fn write<'d, M: post::Post<'d>>(
        &self,
        _: &mut common::Log,
        _: &mut M,
    ) -> Result<(), queue::Full> {
        Ok(())
    }
}

struct Idle;

impl Mail for Idle {
    fn read<'d>(
        &self,
        seen: &mut Vec<usize>,
        packet: &mut post::Packet<'_, 'd>,
        _: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        seen.push(usize::from(packet.from == common::peer(7)));
        None
    }
}

#[test]
fn idle() {
    common::mail(Idle, 16, |t| {
        for turns in 1..=4 {
            t.net.mail(1).packet(Some(common::peer(7)), b"unread");
            assert_eq!(t.pass(), timer::Span::NEVER);
            assert_eq!(t.work.host.turns, turns);
        }
        assert_eq!(t.work.host.seen, [1; 4]);
    });
}

struct Timer;

impl Mail for Timer {
    const REST: timer::Span = timer::Span::ms(4);
    const STEPS: &[io::Step] = &[io::Step::Room, io::Step::Stuck, io::Step::Spent];

    fn write<'d, M: post::Post<'d>>(
        &self,
        host: &mut common::Log,
        _: &mut M,
    ) -> Result<(), queue::Full> {
        if host.turns < Self::STEPS.len() {
            Err(queue::Full)
        } else {
            Ok(())
        }
    }
}

#[test]
fn alarm() {
    common::mail(Timer, 16, |t| {
        t.work.bell.wake(0).wake();
        for i in 0..=5 {
            t.time(i * 5);
            let rest = t.pass();
            assert_eq!(t.work.host.turns, i as usize + 1);
            assert!(rest <= timer::Span::ms(5));
        }
    });
}

struct Again;

impl Mail for Again {
    const RETRY: bool = true;
    fn write<'d, M: post::Post<'d>>(
        &self,
        host: &mut common::Log,
        mail: &mut M,
    ) -> Result<(), queue::Full> {
        if host.turns == 0 {
            let way = post::Way {
                to: common::peer(1),
                flow: 0,
            };
            for _ in 0..2 {
                let mut page = mail.blank()?;
                page.push(b"send").expect("page");
                let right = mail.right()?;
                host.held.push(mail.send(right, page, way));
            }
        } else {
            assert_eq!(host.back.len(), 2);
        }
        Ok(())
    }
}

#[test]
fn again() {
    common::mail(Again, 16, |t| {
        t.work.bell.wake(0).wake();
        t.pass();
        assert_eq!(
            t.net.mail(1).batch(0, Some(libc::EMSGSIZE)).packets.len(),
            2
        );
        t.time(1);
        t.pass();
        assert_eq!(t.work.host.turns, 2);
    });
}

struct Back;

impl Mail for Back {
    const BLANKS: u32 = 10;

    fn write<'d, M: post::Post<'d>>(
        &self,
        host: &mut common::Log,
        mail: &mut M,
    ) -> Result<(), queue::Full> {
        match host.turns {
            0 => {
                for i in 0..10 {
                    let mut page = mail.blank()?;
                    host.seen.push(page.get().as_ptr().addr());
                    page.owner = i;
                    page.push(&[i as u8; 4]).expect("page");
                    let right = mail.right()?;
                    let to = common::peer(i as u16);
                    host.held
                        .push(mail.send(right, page, post::Way { to, flow: 0 }));
                }
                assert_eq!(mail.left(), 0);
            }
            1 => {
                let held = host.held.remove(0);
                let held = mail.take(held).err().expect("on its way");
                assert!(mail.edit(&held).is_none());
                host.held.insert(0, held);
                mail.drop(host.held.pop().expect("last"));
                assert!(mail.blank().is_err(), "kept");
            }
            _ => {
                assert_eq!(mail.left(), 1);
                for (i, held) in host.held.drain(..).enumerate() {
                    let page = mail.edit(&held).expect("home");
                    assert_eq!(page.rest(), &[i as u8; 4]);
                    assert_eq!(page.get().as_ptr().addr(), host.seen[i]);
                    if i % 2 == 0 {
                        let page = mail.take(held).expect("home");
                        assert_eq!(page.owner, i as u32);
                        let held = mail.keep(page);
                        assert_eq!(mail.edit(&held).expect("kept").rest(), &[i as u8; 4]);
                        let page = mail.take(held).expect("kept");
                        mail.free(page);
                    } else {
                        mail.drop(held);
                    }
                    assert_eq!(mail.left(), i as u32 + 2);
                }
            }
        }
        Ok(())
    }
}

#[test]
fn back() {
    common::mail(Back, 16, |t| {
        for _ in 0..2 {
            t.work.bell.wake(0).wake();
            t.pass();
        }
        let mut expected = Vec::new();
        for i in (0..10).rev() {
            use libc::EACCES;
            let error = match i {
                4 => Some(libc::EMSGSIZE),
                7 => Some(EACCES),
                _ => None,
            };
            let group = t.net.mail(1).batch(i, error);
            assert_eq!(group.to, common::peer(i as u16));
            if let Some(code) = error {
                use dope_sys::ring::{Packet, raw::Return};
                let result = Return {
                    word: 0,
                    flags: 0,
                    value: -code,
                }
                .unit();
                let Err(why) = result else { panic!("refusal") };
                expected.push((i as u32, Packet::from(why)));
            }
        }
        use dope_test::play::What;
        assert!(!t.net.at(1).is_flying(What::Packets));
        t.work.bell.wake(0).wake();
        t.pass();
        assert_eq!(t.work.host.turns, 3);
        assert_eq!(t.work.host.back, expected);
    });
}
