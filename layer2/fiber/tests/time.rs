use dope::timer;
use dope_fiber::{Op as _, several::TryJoin as _, time};
use std::{cell, pin, task};

pub mod stand;

struct Polls(u32);

impl dope_fiber::Op for Polls {
    type Output = Result<timer::Tick, time::Elapsed>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        if self.0 == 0 {
            task::Poll::Ready(Ok(turn.now()))
        } else {
            self.0 -= 1;
            task::Poll::Pending
        }
    }
}

#[test]
fn late() {
    let span = timer::Span::ms(250);
    let mut op = pin::pin!(Polls(u32::MAX).timeout(span));
    assert!(stand::timed(op.as_mut(), 0).0.is_pending());
    assert_eq!(
        stand::timed(op.as_mut(), 250),
        (task::Poll::Pending, dope_test::Clock::tick(0).after(span))
    );
    assert_eq!(
        stand::timed(op, 251).0,
        task::Poll::Ready(Err(time::Elapsed { sent: false }))
    );
}

#[test]
fn tie() {
    let mut op = pin::pin!(Polls(1).timeout(timer::Span::ms(2)));
    assert!(stand::timed(op.as_mut(), 7).0.is_pending());
    assert_eq!(
        stand::timed(op, 10).0,
        task::Poll::Ready(Ok(dope_test::Clock::tick(10)))
    );
}

#[test]
fn shared() {
    let end = pin::pin!(time::Deadline::after(timer::Span::ms(5)));
    let (task::Poll::Ready(end), timer::Due::NONE) = stand::timed(end, 0) else {
        panic!("a deadline must answer immediately");
    };
    for (n, want) in [
        (5, Ok(dope_test::Clock::tick(5))),
        (7, Err(time::Elapsed { sent: false })),
        (6, Ok(dope_test::Clock::tick(6))),
    ] {
        let mut op = pin::pin!(Polls(n).timeout_at(end));
        for ms in 0..n.min(6) {
            assert_eq!(
                stand::timed(op.as_mut(), ms.into()),
                (task::Poll::Pending, end)
            );
        }
        assert_eq!(stand::timed(op, n.min(6).into()).0, task::Poll::Ready(want));
    }
}

#[test]
fn until() {
    use dope_fiber::time::Sleep;
    let end = dope_test::Clock::tick(0).after(timer::Span::ms(5));
    let mut op = pin::pin!(Sleep::until(end));
    assert_eq!(stand::timed(op.as_mut(), 3), (task::Poll::Pending, end));
    assert_eq!(stand::timed(op, 6).0, task::Poll::Ready(()));
    let op = pin::pin!(Sleep::until(timer::Due::PAST));
    assert_eq!(stand::timed(op, 0).0, task::Poll::Ready(()));
    let op = pin::pin!(Sleep::until(timer::Due::NONE));
    assert_eq!(stand::timed(op, 0), (task::Poll::Pending, timer::Due::NONE));
}

#[test]
fn never() {
    let op = pin::pin!(time::sleep(timer::Span::NEVER));
    assert_eq!(stand::timed(op, 0), (task::Poll::Pending, timer::Due::NONE));
}

#[test]
fn zero() {
    let late = Err(time::Elapsed { sent: false });
    let none = timer::Span::ZERO;
    let op = pin::pin!(time::sleep(none));
    assert_eq!(stand::timed(op, 3).0, task::Poll::Ready(()));
    let end = pin::pin!(time::Deadline::after(none));
    let (task::Poll::Ready(end), _) = stand::timed(end, 3) else {
        panic!("a deadline must answer immediately");
    };
    for (count, want) in [(0, Ok(dope_test::Clock::tick(3))), (1, late)] {
        let op = pin::pin!(Polls(count).timeout(none));
        assert_eq!(stand::timed(op, 3).0, task::Poll::Ready(want));
        let op = pin::pin!(Polls(count).timeout_at(end));
        assert_eq!(stand::timed(op, 3).0, task::Poll::Ready(want));
    }
}

#[test]
fn now() {
    let begun = dope_test::Clock::at(7);
    stand::turn(begun, |turn| {
        use dope_fiber::time::Now;
        let now = pin::pin!(Now).poll(turn);
        assert_eq!(now, task::Poll::Ready(begun));
    });
}

#[derive(Debug, Eq, PartialEq)]
enum Bad {
    Late(bool),
    Named(&'static str),
    Wrong,
}

impl From<time::Elapsed> for Bad {
    fn from(late: time::Elapsed) -> Self {
        Self::Late(late.sent)
    }
}

#[derive(Clone, Copy)]
enum Part {
    Read,
    Line,
    Sent(&'static str),
    Done,
    Kept,
    Wrong,
}

impl dope_fiber::Op for Part {
    type Output = Result<u8, Bad>;

    fn poll(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<Self::Output> {
        match *self {
            Self::Done | Self::Kept => task::Poll::Ready(Ok(1)),
            Self::Wrong => task::Poll::Ready(Err(Bad::Wrong)),
            _ => task::Poll::Pending,
        }
    }

    fn late(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> time::Late<Self::Output> {
        match *self {
            Self::Sent(name) => time::Late::Told(Err(Bad::Named(name))),
            _ => time::Late::Unsent,
        }
    }

    fn is_kept(&self) -> bool {
        !matches!(self, Self::Read | Self::Done)
    }
}

fn over<T>(op: impl dope_fiber::Op<Output = Result<T, Bad>>) -> Bad {
    let mut op = pin::pin!(op.timeout(timer::Span::ms(5)));
    assert!(stand::timed(op.as_mut(), 0).0.is_pending());
    match stand::timed(op, 6).0 {
        task::Poll::Ready(Err(bad)) => bad,
        _ => panic!("the time was over"),
    }
}

#[dope_fiber::fiber]
async fn opaque(part: Part) -> Result<u8, Bad> {
    part.await
}

#[test]
fn one() {
    assert_eq!(over(Part::Read), Bad::Late(false));
    assert_eq!(over(Part::Line), Bad::Late(false));
    assert_eq!(over(Part::Sent("a")), Bad::Named("a"));
    assert_eq!(over(opaque(Part::Read)), Bad::Late(true));
    assert_eq!(
        over(Part::Sent("a").timeout(timer::Span::ms(50))),
        Bad::Named("a")
    );
}

#[test]
fn mixed() {
    assert_eq!(over((Part::Read, Part::Read).try_join()), Bad::Late(false));
    assert_eq!(over((Part::Read, Part::Line).try_join()), Bad::Late(false));
    assert_eq!(
        over((Part::Read, Part::Sent("a")).try_join()),
        Bad::Named("a")
    );
    assert_eq!(
        over((Part::Done, Part::Read, Part::Read).try_join()),
        Bad::Late(false)
    );
    assert_eq!(
        over((Part::Kept, Part::Read, Part::Read).try_join()),
        Bad::Late(true)
    );
    assert_eq!(
        over((Part::Kept, Part::Read, Part::Sent("b")).try_join()),
        Bad::Named("b")
    );
    assert_eq!(
        over(((Part::Read, Part::Sent("deep")).try_join(), Part::Read).try_join()),
        Bad::Named("deep")
    );
    assert_eq!(
        over([Part::Read, Part::Read, Part::Read].try_join()),
        Bad::Late(false)
    );
    assert_eq!(
        over([Part::Read, Part::Kept, Part::Read].try_join()),
        Bad::Late(true)
    );
    assert_eq!(
        over([Part::Kept, Part::Sent("a"), Part::Read].try_join()),
        Bad::Named("a")
    );
}

struct Lined<'a>(&'a cell::Cell<bool>);

impl Drop for Lined<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

impl dope_fiber::Op for Lined<'_> {
    type Output = Result<u8, Bad>;

    fn poll(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<Self::Output> {
        self.0.set(true);
        task::Poll::Pending
    }

    fn is_kept(&self) -> bool {
        true
    }
}

#[test]
fn unsent() {
    use dope_fiber::several::Join as _;
    let limit = timer::Span::ms(5);
    let lined = cell::Cell::new(false);
    let mut both = pin::pin!((Lined(&lined).timeout(limit), Part::Read).join());
    assert!(stand::timed(both.as_mut(), 0).0.is_pending() && lined.get());
    assert!(stand::timed(both.as_mut(), 6).0.is_pending());
    assert!(!lined.get(), "a write told as not sent stands in line");
    let mut row = pin::pin!([Lined(&lined).timeout(limit), Lined(&lined).timeout(limit)].join());
    assert!(stand::timed(row.as_mut(), 0).0.is_pending() && lined.get());
    assert!(stand::timed(row, 6).0.is_ready() && !lined.get());
}

#[test]
fn raced() {
    assert_eq!(over(Part::Read.race(Part::Read)), Bad::Late(false));
    assert_eq!(over(Part::Read.race(Part::Sent("b"))), Bad::Named("b"));
    assert_eq!(over(Part::Line.race_ok(Part::Read)), Bad::Late(false));
    assert_eq!(over(Part::Read.race_ok(Part::Sent("b"))), Bad::Named("b"));
    assert_eq!(over(Part::Wrong.race_ok(Part::Read)), Bad::Late(true));
}

#[test]
fn causes() {
    use dope::{Away, Unsure};
    use std::error::Error as _;
    let late = |sent| time::Elapsed { sent };
    let is_away = late(false).source().is_some_and(|cause| cause.is::<Away>());
    let is_open = late(true)
        .source()
        .is_some_and(|cause| cause.is::<Unsure>());
    assert!(is_away && is_open);
}
