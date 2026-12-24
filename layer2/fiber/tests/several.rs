use dope::timer;
use dope_fiber::{several, time};
use std::{cell, pin, task};

pub mod stand;

fn ask<F: dope_fiber::Op>(op: pin::Pin<&mut F>, ms: u64) -> task::Poll<F::Output> {
    stand::timed(op, ms).0
}

fn wait(ms: u32) -> impl dope_fiber::Op<Output = u32> {
    dope_fiber::Fiber::new(async move |fiber| {
        use dope_fiber::{Await, time::sleep};
        sleep(timer::Span::ms(ms.into())).wait(fiber).await;
        ms
    })
}

fn watch(mark: stand::Mark<'_>) -> impl dope_fiber::Op<Output = u32> {
    dope_fiber::Fiber::new(async move |fiber| {
        use dope_fiber::Await;
        let _mark = mark;
        wait(9).wait(fiber).await
    })
}

#[test]
fn select() {
    use dope_fiber::Op;
    let drops = cell::Cell::new(0);
    let mut op = pin::pin!(watch(stand::Mark(&drops)).select(wait(4)));
    assert!(ask(op.as_mut(), 0).is_pending());
    assert!(ask(op.as_mut(), 4).is_pending());
    assert!(matches!(
        ask(op.as_mut(), 5),
        task::Poll::Ready(several::Either::Right(4))
    ));
    assert_eq!(drops.get(), 1);
}

#[test]
fn race() {
    use dope_fiber::Op;
    let mut op = pin::pin!(wait(4).race(wait(1)));
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!(ask(op, 5), task::Poll::Ready(4));
}

#[test]
fn good() {
    use dope_fiber::Op;
    for (one, two, end, want) in [
        (Err(1), Ok(4), 5, Ok(4)),
        (Ok(4), Err(1), 5, Ok(4)),
        (Ok(1), Ok(4), 2, Ok(1)),
        (Err(1), Err(4), 5, Err(4)),
        (Err(4), Err(1), 5, Err(4)),
    ] {
        let mut op = pin::pin!(result(one).race_ok(result(two)));
        for ms in 0..end {
            assert!(ask(op.as_mut(), ms).is_pending(), "{one:?} {two:?} {ms}");
        }
        assert_eq!(ask(op, end), task::Poll::Ready(want));
    }
    let drops = cell::Cell::new(0);
    let slow = dope_fiber::Fiber::new(async |fiber| {
        use dope_fiber::Await;
        let _mark = stand::Mark(&drops);
        wait(9).wait(fiber).await;
        Ok(9)
    });
    let mut op = pin::pin!(slow.race_ok(result(Ok(1))));
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!(ask(op.as_mut(), 2), task::Poll::Ready(Ok(1)));
    assert_eq!(drops.get(), 1);
}

#[test]
fn now() {
    use dope_fiber::Op;
    let drops = cell::Cell::new(0);
    let op = pin::pin!(watch(stand::Mark(&drops)).now_or_never());
    assert_eq!(ask(op, 0), task::Poll::Ready(None));
    assert_eq!(drops.get(), 1);
    assert_eq!(
        ask(pin::pin!(ready(5).now_or_never()), 0),
        task::Poll::Ready(Some(5))
    );
}

#[test]
fn group() {
    let mut group = pin::pin!(several::Group::<_, 2>::default());
    for ms in [40, 10] {
        group.as_mut().vacant().expect("place").insert(wait(ms));
    }
    let mut begun = 0;
    for (end, want) in [(11, 10), (22, 10), (33, 10), (41, 40)] {
        assert_eq!(group.as_mut().len(), 2);
        assert!(group.as_mut().vacant().is_none());
        assert!(ask(pin::pin!(group.as_mut().next()), begun).is_pending());
        assert!(ask(pin::pin!(group.as_mut().next()), end - 1).is_pending());
        assert_eq!(
            ask(pin::pin!(group.as_mut().next()), end),
            task::Poll::Ready(Some(want))
        );
        if want == 10 {
            group.as_mut().vacant().expect("refill").insert(wait(10));
        }
        begun = end;
    }
    assert_eq!(
        ask(pin::pin!(group.as_mut().next()), 44),
        task::Poll::Ready(Some(10))
    );
    assert!(group.as_mut().is_empty());
    assert_eq!(ask(pin::pin!(group.next()), 44), task::Poll::Ready(None));
}

fn ready(n: u32) -> impl dope_fiber::Op<Output = u32> {
    dope_fiber::Fiber::new(async move |_fiber| n)
}

#[test]
fn fair() {
    let mut group = pin::pin!(several::Group::<_, 3>::default());
    for n in 0..3 {
        group.as_mut().vacant().expect("place").insert(ready(n));
    }
    for n in [0, 1, 2, 0, 1, 2] {
        assert_eq!(
            ask(pin::pin!(group.as_mut().next()), 0),
            task::Poll::Ready(Some(n))
        );
        group.as_mut().vacant().expect("refill").insert(ready(n));
    }
}

struct Seen<'a>(&'a cell::RefCell<Vec<u32>>, u32, u32);

impl dope_fiber::Op for Seen<'_> {
    type Output = u32;

    fn poll(mut self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<u32> {
        self.0.borrow_mut().push(self.1);
        if self.2 == 0 {
            return task::Poll::Ready(self.1);
        }
        self.2 -= 1;
        task::Poll::Pending
    }
}

#[test]
fn order() {
    let seen = cell::RefCell::default();
    let mut group = pin::pin!(several::Group::<_, 4>::default());
    for (come, looks, order) in [
        (
            &[(1, 2), (2, 1), (3, 2), (4, 9)][..],
            &[1, 2, 3, 4][..],
            None,
        ),
        (&[], &[1, 2], Some(2)),
        (&[(5, 0)], &[3, 4, 5], Some(5)),
        (&[(6, 1)], &[6, 1], Some(1)),
        (&[(7, 0)], &[3], Some(3)),
        (&[], &[4, 6], Some(6)),
        (&[], &[7], Some(7)),
        (&[], &[4], None),
    ] {
        for &(id, left) in come {
            let place = group.as_mut().vacant().expect("place");
            place.insert(Seen(&seen, id, left));
        }
        let got = ask(pin::pin!(group.as_mut().next()), 0);
        assert_eq!(seen.take(), looks);
        assert_eq!(
            got,
            order.map_or(task::Poll::Pending, |id| task::Poll::Ready(Some(id)))
        );
    }
}

#[test]
fn myself() {
    let mut group = pin::pin!(several::Group::<_, 2>::default());
    for n in [1, 2] {
        let op = dope_fiber::Fiber::new(async move |fiber| {
            use dope_fiber::Await;
            let mut data = [n; 32];
            let slice = &mut data[..];
            wait(n).wait(fiber).await;
            slice[1] += 1;
            slice[1]
        });
        group.as_mut().vacant().expect("place").insert(op);
    }
    assert!(ask(pin::pin!(group.as_mut().next()), 0).is_pending());
    for ms in [2, 3] {
        assert_eq!(
            ask(pin::pin!(group.as_mut().next()), ms),
            task::Poll::Ready(Some(ms as u32))
        );
    }
}

/// one more is taken only while there is a place, and before the group is looked at
#[test]
fn beside() {
    let seen = cell::RefCell::default();
    let mut group = pin::pin!(several::Group::<_, 2>::default());
    for (id, polls) in [(1, 1), (2, 0)] {
        let mut op = pin::pin!(group.as_mut().beside(Seen(&seen, id, polls)));
        for _ in 0..polls {
            assert!(
                ask(op.as_mut(), 0).is_pending(),
                "an empty group ends nothing"
            );
        }
        let task::Poll::Ready(several::Either::Left((got, place))) = ask(op, 0) else {
            panic!("a place")
        };
        assert_eq!(got, id);
        place.insert(Seen(&seen, 10 * id, 1));
    }
    assert_eq!(seen.take(), [1, 1, 2]);
    let mut op = pin::pin!(group.as_mut().beside(Seen(&seen, 3, 0)));
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!(seen.take(), [10, 20], "a full group takes nobody");
    let done = ask(op, 0);
    assert!(matches!(
        done,
        task::Poll::Ready(several::Either::Right(10))
    ));
    assert_eq!(seen.take(), [10]);
    let done = ask(pin::pin!(group.as_mut().beside(Seen(&seen, 4, 9))), 0);
    assert!(matches!(
        done,
        task::Poll::Ready(several::Either::Right(20))
    ));
    assert_eq!(seen.take(), [4, 20], "the new one first");
    assert!(group.is_empty());
}

/// the operation is dropped when one of the group is done, the others stay
#[test]
fn stays() {
    let [one, two] = [0, 0].map(cell::Cell::new);
    let member = |ms, count| {
        dope_fiber::Fiber::new(async move |fiber| {
            use dope_fiber::Await;
            let _mark = stand::Mark(count);
            wait(ms).wait(fiber).await
        })
    };
    let mut group = pin::pin!(several::Group::<_, 3>::default());
    for (ms, count) in [(4, &one), (20, &two)] {
        let place = group.as_mut().vacant().expect("place");
        place.insert(member(ms, count));
    }
    let drops = cell::Cell::new(0);
    {
        let mut op = pin::pin!(group.as_mut().beside(watch(stand::Mark(&drops))));
        assert!(ask(op.as_mut(), 0).is_pending());
        let done = ask(op, 5);
        assert!(matches!(done, task::Poll::Ready(several::Either::Right(4))));
    }
    assert_eq!((drops.get(), one.get(), two.get()), (1, 1, 0));
    assert_eq!(group.len(), 1);
}

fn result(value: Result<u32, u32>) -> impl dope_fiber::Op<Output = Result<u32, u32>> {
    dope_fiber::Fiber::new(async move |fiber| {
        use dope_fiber::Await;
        let (Ok(ms) | Err(ms)) = value;
        wait(ms).wait(fiber).await;
        value
    })
}

#[test]
fn pass() {
    use dope::timer::Due;
    use dope_fiber::Await;
    use several::TryJoin;
    let a = result(Ok(30));
    let b = dope_fiber::Fiber::new(async |fiber| Ok(u64::from(wait(10).wait(fiber).await)));
    let c = dope_fiber::Fiber::new(async |fiber| Ok(wait(20).wait(fiber).await == 20));
    let mut op = pin::pin!((a, b, c).try_join());
    for (ms, end) in [(0, 10), (20, 20), (30, 30)] {
        use crate::stand::ZERO;
        let due = ZERO.after(timer::Span::ms(end));
        assert_eq!(stand::timed(op.as_mut(), ms), (task::Poll::Pending, due));
    }
    assert_eq!(
        stand::timed(op, 40),
        (task::Poll::Ready(Ok((30, 10, true))), Due::NONE)
    );
}

#[test]
fn fails() {
    use dope_fiber::Await;
    use several::TryJoin;
    let drops = cell::Cell::new(0);
    let mut body = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        let mark = stand::Mark(&drops);
        let a = dope_fiber::Fiber::new(async move |fiber| {
            let _mark = mark;
            Ok(wait(30).wait(fiber).await)
        });
        let value = (a, result(Err(10))).try_join().wait(fiber).await;
        assert_eq!(drops.get(), 1);
        value
    }));
    assert!(ask(body.as_mut(), 0).is_pending());
    assert_eq!(ask(body, 20), task::Poll::Ready(Err(10)));
}

#[test]
fn join() {
    use several::Join;
    let mut op = pin::pin!((result(Err(10)), wait(20)).join());
    assert!(ask(op.as_mut(), 0).is_pending());
    assert!(ask(op.as_mut(), 20).is_pending());
    assert_eq!(ask(op, 30), task::Poll::Ready((Err(10), 20)));
}

#[test]
fn five() {
    use several::{Join, TryJoin};
    let op = (ready(1), ready(2), ready(3), ready(4), ready(5)).join();
    let want = (1, 2, 3, 4, 5);
    assert_eq!(ask(pin::pin!(op), 0), task::Poll::Ready(want));
    let [a, b, c, d, e] = [1, 2, 3, 4, 5].map(Ok).map(result);
    let mut op = pin::pin!((a, b, c, d, e).try_join());
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!(ask(op, 10), task::Poll::Ready(Ok(want)));
}

#[test]
fn row() {
    use several::{Join, TryJoin};
    let times = [30, 10, 20];
    let mut all = pin::pin!(times.map(wait).join());
    let mut good = pin::pin!(times.map(Ok).map(result).try_join());
    let mut bad = pin::pin!([Ok(30), Err(10), Err(20)].map(result).try_join());
    assert!(ask(bad.as_mut(), 0).is_pending());
    assert!(matches!(ask(bad, 20), task::Poll::Ready(Err(10))));
    for ms in [0, 20, 30] {
        assert!(ask(all.as_mut(), ms).is_pending());
        assert!(ask(good.as_mut(), ms).is_pending());
    }
    assert_eq!(ask(all, 40).map(|it| it.eq(times)), task::Poll::Ready(true));
    assert_eq!(
        ask(good, 40).map_ok(|it| it.eq(times)),
        task::Poll::Ready(Ok(true))
    );
}

struct Once<'a> {
    polls: &'a cell::Cell<u32>,
    _mark: stand::Mark<'a>,
}

impl dope_fiber::Op for Once<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        self.polls.set(self.polls.get() + 1);
        task::Poll::Ready(())
    }
}

#[test]
fn once() {
    use several::Join;
    let polls = cell::Cell::new(0);
    let drops = cell::Cell::new(0);
    let count = Once {
        polls: &polls,
        _mark: stand::Mark(&drops),
    };
    let mut op = pin::pin!((count, wait(20)).join());
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!(drops.get(), 1);
    assert!(ask(op.as_mut(), 10).is_pending());
    assert_eq!(ask(op, 30), task::Poll::Ready(((), 20)));
    assert_eq!(polls.get(), 1);
}

#[test]
fn inner() {
    use dope_fiber::Op;
    use several::{Join, TryJoin};
    let mut all = pin::pin!(((result(Ok(10)), result(Ok(20))).try_join(), wait(30)).join());
    assert!(ask(all.as_mut(), 0).is_pending());
    assert!(ask(all.as_mut(), 30).is_pending());
    assert_eq!(ask(all, 40), task::Poll::Ready((Ok((10, 20)), 30)));
    let mut select = pin::pin!((result(Ok(10)), result(Ok(20))).try_join().select(wait(30)));
    assert!(ask(select.as_mut(), 0).is_pending());
    assert!(matches!(
        ask(select, 30),
        task::Poll::Ready(several::Either::Left(Ok((10, 20))))
    ));
}

fn own(n: u32) -> impl dope_fiber::Op<Output = u32> {
    dope_fiber::Fiber::new(async move |fiber| {
        use dope_fiber::Await;
        let mut data = [n; 32];
        let slice = &mut data[..];
        wait(10).wait(fiber).await;
        wait(10).wait(fiber).await;
        slice[1] += 1;
        slice[1]
    })
}

#[test]
fn borrow() {
    use several::Join;
    let mut pair = pin::pin!((own(1), own(2)).join());
    let mut row = pin::pin!([own(3), own(4)].join());
    for ms in [0, 20] {
        assert!(ask(pair.as_mut(), ms).is_pending());
        assert!(ask(row.as_mut(), ms).is_pending());
    }
    assert_eq!(ask(pair, 40), task::Poll::Ready((2, 3)));
    assert_eq!(
        ask(row, 40).map(|it| it.eq([4, 5])),
        task::Poll::Ready(true)
    );
}

/// a cache of the even numbers, counting its fetches and its lookups
#[derive(Default)]
struct Even(cell::Cell<u32>, cell::Cell<u32>);

type Answer = Result<u32, time::Elapsed>;

impl several::Hits<u32> for &Even {
    type Out = Answer;

    fn hit(self, key: &u32, _: timer::Tick) -> Option<Answer> {
        self.1.update(|count| count + 1);
        key.is_multiple_of(2).then_some(Ok(key * 10))
    }
}

impl Even {
    fn fetch(&self, key: u32) -> impl dope_fiber::Op<Output = Answer> {
        self.0.update(|count| count + 1);
        dope_fiber::Fiber::new(async move |fiber| {
            use dope_fiber::Await;
            Ok(wait(key).wait(fiber).await)
        })
    }

    fn get(&self, key: u32) -> impl dope_fiber::Op<Output = Answer> {
        use dope_fiber::several::Near;
        Near::new(self, key, Self::fetch)
    }
}

/// only a miss waits: alone, joined, and with a timeout
#[test]
fn near() {
    use dope_fiber::several::Join;
    let even = Even::default();
    let mut op = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        use dope_fiber::Await;
        use std::ops;
        let first = even.get(2).wait(fiber).now();
        assert!(matches!(first, ops::ControlFlow::Break(Ok(20))));
        (even.get(4), even.get(3)).join().wait(fiber).await
    }));
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!(even.0.get(), 1);
    assert_eq!(ask(op.as_mut(), 4), task::Poll::Ready((Ok(40), Ok(3))));
    let mut op = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        use dope_fiber::{Await, Op};
        let limit = timer::Span::ms(1);
        let hit = even.get(6).timeout(limit).wait(fiber).await;
        (hit, even.get(5).timeout(limit).wait(fiber).await)
    }));
    assert!(ask(op.as_mut(), 0).is_pending());
    let late = time::Elapsed { sent: true };
    assert_eq!(ask(op, 2), task::Poll::Ready((Ok(60), Err(late))));
    let even = Even::default();
    let mut op = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        use dope_fiber::Await;
        use std::ops;
        let ops::ControlFlow::Continue(look) = even.get(7).wait(fiber).now() else {
            panic!("at hand")
        };
        assert_eq!((even.0.get(), even.1.get()), (0, 1), "made where it waits");
        look.await
    }));
    assert!(ask(op.as_mut(), 0).is_pending());
    assert_eq!((even.0.get(), even.1.get()), (1, 1), "looked for once");
    assert_eq!(ask(op, 8), task::Poll::Ready(Ok(7)));
}
