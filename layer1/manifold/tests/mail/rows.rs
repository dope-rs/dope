use crate::{common, lane};
use dope::timer;
use dope_manifold::{desk, io, keep, post};

pub(super) type Host<'d> = common::Host<'d, 1>;

pub(super) trait Check<'d> {
    type Work: keep::Keep<'d, Host<'d>>;
    fn check(&self, work: &mut Self::Work, host: &mut Host<'d>, seen: &io::Seen<'_, 'd>);
}

pub(super) struct Rows<T>(pub(super) T);

impl<'d, T: Check<'d>> post::Courier<'d> for Rows<T> {
    type Host = Host<'d>;
    type Work = T::Work;
    const RX: usize = 64;
    const TX: usize = 128;
    const UNITS: u32 = 64;

    fn packet<M: post::Post<'d>>(
        &mut self,
        _: &mut Self::Work,
        _: &mut Self::Host,
        _: &mut post::Packet<'_, 'd>,
        _: &mut post::Wire<'d, M>,
    ) -> Option<post::Way> {
        panic!("unexpected packet")
    }

    fn turn<M: post::Post<'d>>(
        &mut self,
        work: &mut Self::Work,
        host: &mut Self::Host,
        io: &mut post::Wire<'d, M>,
    ) -> Result<(), io::Step> {
        self.0.check(work, host, &(&io.pass).into());
        host.turns += 1;
        Ok(())
    }
}

type Peers<'d> = keep::Table<(desk::Wait<'d, lane::Pool<1>>, keep::Plain<u32>), 4>;

pub(super) fn turns<'d, C: post::Courier<'d, Host = Host<'d>>>(
    t: &mut common::Lab<'_, 'd, C, 8, 1>,
    n: usize,
) {
    t.work.bell.wake(0).wake();
    for _ in 0..n {
        t.pass();
    }
    assert_eq!(t.work.host.turns, n);
}

struct Places;

impl<'d> Check<'d> for Places {
    type Work = Peers<'d>;
    fn check(&self, work: &mut Self::Work, host: &mut Host<'d>, _: &io::Seen<'_, 'd>) {
        use std::ptr::from_ref;
        let mut slots = [0; 4];
        for (at, address) in slots.iter_mut().enumerate() {
            let member = work.open(host, timer::Due::NONE).expect("room");
            assert_eq!(member.row(), at as u32);
            *address = from_ref(member.own).addr();
            member.own.1.0 = 42;
        }
        assert!(work.open(host, timer::Due::NONE).is_none());
        for row in [1, 2] {
            work.at(row).expect("open").close(host);
            assert!(work.at(row).is_none());
        }
        assert_eq!(work.count(), 2);
        for row in [2, 1] {
            let member = work.open(host, timer::Due::NONE).expect("returned");
            assert_eq!(member.row(), row);
            assert_eq!(from_ref(member.own).addr(), slots[row as usize]);
            assert_eq!(member.own.1.0, 0);
        }
        assert_eq!(work.count(), 4);
        assert!(work.at(4).is_none());
        for (touch, first) in [(&[][..], 0), (&[0], 3), (&[3, 3], 2), (&[1, 0], 2)] {
            for &row in touch {
                work.at(row).expect("open").touch();
            }
            assert_eq!(work.first().expect("oldest").row(), first);
        }
        work.at(2).expect("open").close(host);
        for row in [3, 1, 0] {
            let member = work.first().expect("left");
            assert_eq!(member.row(), row);
            member.close(host);
        }
        assert!(work.first().is_none());
    }
}

#[test]
fn places() {
    common::rows(Rows(Places), |t| turns(t, 1));
}

struct Woken;

impl<'d> Check<'d> for Woken {
    type Work = Peers<'d>;
    fn check(&self, work: &mut Self::Work, host: &mut Host<'d>, seen: &io::Seen<'_, 'd>) {
        let wake = seen.wake();
        let rows: &[u32] = match host.turns {
            0 => {
                for _ in 0..4 {
                    work.open(host, timer::Due::NONE).expect("peer");
                }
                work.at(0).expect("open").close(host);
                wake.part(1).wake();
                &[3]
            }
            1 => &[1, 2],
            2 => &[3],
            3 => {
                work.at(2).expect("open").close(host);
                assert_eq!(work.open(host, timer::Due::NONE).expect("reuse").row(), 2);
                for row in [3, 1] {
                    assert_eq!(work.ready().expect("woken").row(), row);
                }
                assert!(work.ready().is_none());
                &[1, 2, 3]
            }
            4 => {
                work.at(2).expect("open").close(host);
                work.open(host, timer::Due::NONE)
                    .expect("reopen")
                    .wake(wake)
                    .wake();
                &[]
            }
            _ => {
                for row in [1, 3, 2] {
                    assert_eq!(work.ready().expect("fresh").row(), row);
                }
                assert!(work.ready().is_none());
                &[]
            }
        };
        for &row in rows {
            work.at(row).expect("peer").wake(wake).wake();
        }
    }
}

#[test]
fn woken() {
    common::rows(Rows(Woken), |t| turns(t, 6));
}

struct Wait<const READ: bool>;

impl<'d, const READ: bool> Check<'d> for Wait<READ> {
    type Work = Peers<'d>;
    fn check(&self, work: &mut Self::Work, host: &mut Host<'d>, seen: &io::Seen<'_, 'd>) {
        use dope_manifold::desk::Look;
        let turn = host.turns;
        if turn == 0 {
            for query in *b"12" {
                let member = work.open(host, timer::Due::NONE).expect("peer");
                let wake = member.wake(seen.wake());
                let (wait, value) = member.own;
                value.0 = u32::from(query);
                let Look::Idle(idle) = wait.look(&host.desk) else {
                    panic!("new wait")
                };
                idle.ask(&mut host.desk, wake, query);
            }
        } else if READ {
            for (row, answer) in (0..).zip([b"a", b"b"]) {
                let peer = if turn == 1 {
                    work.ready()
                } else {
                    work.at(row)
                };
                let (wait, value) = peer.expect("peer").own;
                assert_eq!(value.0, u32::from(b'1') + row);
                let Look::Done(_, mut busy) = wait.look(&host.desk) else {
                    panic!("answer")
                };
                assert_eq!(busy.bytes(), answer);
                if turn == 2 {
                    assert_eq!(busy.take(1), answer);
                    busy.end();
                }
            }
        }
    }
}

pub(super) fn dial<'d, C: post::Courier<'d, Host = Host<'d>>>(
    t: &mut common::Lab<'_, 'd, C, 8, 1>,
    sent: &[u8],
) {
    use dope_test::play::What;
    t.pass();
    t.net.at(2).done(What::Connect);
    t.pass();
    assert_eq!(t.net.at(2).sent(16), sent);
    t.pass();
}

pub(super) fn reply<'d, C: post::Courier<'d, Host = Host<'d>>>(
    t: &mut common::Lab<'_, 'd, C, 8, 1>,
    bytes: &[u8],
) {
    t.net.at(2).bytes(bytes);
    t.pass();
    t.pass();
}

fn pair<const READ: bool>(t: &mut common::Lab<'_, '_, Rows<Wait<READ>>, 8, 1>) {
    t.work.bell.wake(0).wake();
    dial(t, b"1\n2\n");
    reply(t, b"ab");
    assert_eq!(t.net.at(2).room(), 2, "the page of the lane is home");
}

#[test]
fn kept() {
    common::rows(Rows(Wait::<true>), |t| {
        pair(t);
        t.work.bell.wake(0).wake();
        t.pass();
        assert_eq!(t.work.host.turns, 3);
    });
}

#[test]
fn deaf() {
    common::rows(Rows(Wait::<false>), |t| {
        pair(t);
        assert_eq!(t.work.host.turns, 2);
    });
}

struct Wide;

impl<'d> Check<'d> for Wide {
    type Work = keep::Table<keep::Plain<u64>, { 1 << 19 }>;
    fn check(&self, work: &mut Self::Work, host: &mut Host<'d>, seen: &io::Seen<'_, 'd>) {
        if work.count() == 0 {
            for _ in 0..10 {
                work.open(host, timer::Due::NONE).expect("peer");
            }
            work.at(9).expect("nine").wake(seen.wake()).wake();
        } else {
            assert_eq!(work.ready().expect("bell").row(), 9);
            assert!(work.ready().is_none());
        }
    }
}

#[test]
fn far() {
    use dope_test::Child;
    Child::new("rows::wide").lives();
}

#[test]
#[ignore = "run by far"]
fn wide() {
    use dope_test::Resident;
    let before = Resident::now().expect("before");
    common::rows(Rows(Wide), |t| {
        turns(t, 2);
        let more = before.since().expect("after");
        assert!(more < 1_000_000, "{more} bytes");
    });
}

struct Late;

impl<'d> Check<'d> for Late {
    type Work = keep::Table<keep::Plain<u64>, 1000>;
    fn check(&self, work: &mut Self::Work, host: &mut Host<'d>, seen: &io::Seen<'_, 'd>) {
        use dope::timer::Span;
        let start = seen.now;
        for ms in [20, 10, 30] {
            work.open(host, start.after(Span::ms(ms))).expect("row");
        }
        work.at(1).expect("open").set(start.after(Span::ms(40)));
        work.at(2).expect("open").close(host);
        assert_eq!(work.open(host, timer::Due::NONE).expect("reuse").row(), 2);
        for (ms, row) in [(21, 0), (41, 1)] {
            use dope_test::Clock;
            let now = Clock::end(start, Span::ms(ms));
            assert!(work.due().is_past(now));
            assert_eq!(work.late(now).expect("due").row(), row);
            if row == 0 {
                assert!(work.due().is_past(Clock::end(start, Span::ms(41))));
            }
            assert!(work.late(now).is_none());
        }
        assert!(work.due().is_none());
    }
}

#[test]
fn late() {
    common::rows(Rows(Late), |t| turns(t, 1));
}
