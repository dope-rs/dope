extern crate dope_fiber;

use dope_fiber::{place, time};
use std::{cell, pin, task};

pub mod stand;

fn run<F: dope_fiber::Op>(op: F, polls: u64) -> F::Output {
    let mut op = pin::pin!(op);
    finish(polls, |turn| op.as_mut().poll(turn))
}

fn finish<T>(polls: u64, mut poll: impl FnMut(&mut dope_fiber::Turn<'_>) -> task::Poll<T>) -> T {
    use dope_test::Clock;
    for at in 1..polls {
        assert!(stand::turn(Clock::at(at), &mut poll).is_pending());
    }
    let task::Poll::Ready(value) = stand::turn(Clock::at(polls), poll) else {
        panic!("pending")
    };
    value
}

/// a std future that is ready at once
fn now<T>(future: impl Future<Output = T>) -> T {
    use std::task::{Context, Waker};
    let mut cx = Context::from_waker(Waker::noop());
    let task::Poll::Ready(value) = pin::pin!(future).poll(&mut cx) else {
        panic!("pending")
    };
    value
}

/// the times of two turns
#[dope_fiber::fiber]
async fn pair() -> u64 {
    stand::Count(1).await * 10 + stand::Count(1).await
}

#[dope_fiber::body]
async fn both(frame: &mut dope_fiber::Frame) -> u64 {
    stand::Count(1).await * 10 + stand::Count(1).await
}

enum Case {
    Both,
    Hand,
    Inner,
    Call,
    One,
    Three,
    Named,
    Near,
    Far,
    List,
}

impl place::Make for Case {
    type Input = Self;
    type Output<'l> = u64;

    async fn make<'l>(case: Self, fiber: &'l mut dope_fiber::Frame) -> u64
    where
        Self: 'l,
    {
        use dope_fiber::{Await, Service};
        match case {
            Self::Both => both(fiber).await,
            Self::Hand => {
                stand::Count(1).wait(fiber).await * 10 + stand::Count(1).wait(fiber).await
            }
            Self::Inner => inner(fiber).await,
            Self::Call => call(fiber).await,
            Self::One => One.serve(4, fiber).await,
            Self::Three => Three.serve((1, (2, 3)), fiber).await,
            Self::Named => Named.serve(7, fiber).await,
            Self::Near => near(fiber).await,
            Self::Far => Far.serve(7, fiber).await,
            Self::List => {
                let mut list = List(Vec::new());
                list.serve(7, fiber).await;
                list.0.into_iter().sum()
            }
        }
    }
}

struct Read;

impl place::Show<Case> for Read {
    type Out = u64;

    fn show<'l>(self, value: u64, _: &mut dope_fiber::Turn<'_>) -> u64
    where
        Case: 'l,
    {
        value
    }
}

fn check(case: Case, polls: u64) -> u64 {
    use dope_fiber::place::Cell;
    let mut cell = pin::pin!(Cell::<Case, { <Case as place::Make>::SIZE }>::default());
    cell.as_mut().begin(case);
    finish(polls, |turn| cell.as_mut().poll(turn, Read))
}

#[test]
fn same() {
    let hand = dope_fiber::Fiber::new(async move |fiber| {
        use dope_fiber::Await;
        stand::Count(1).wait(fiber).await * 10 + stand::Count(1).wait(fiber).await
    });
    assert_eq!(run(hand, 3), 23);
    assert_eq!(run(pair(), 3), 23);
    assert_eq!(check(Case::Both, 3), check(Case::Hand, 3));
}

#[dope_fiber::body]
async fn inner(fiber: &mut dope_fiber::Frame) -> u64 {
    let child = async move { stand::Count(1).await };
    child.await + stand::Count(1).await
}

#[dope_fiber::fiber]
async fn local(first: Result<(), u8>) -> Result<u64, u8> {
    let a = async move { first };
    let b = async move { Ok(stand::Count(1).await) };
    let answer = async {
        a.await?;
        b.await
    }
    .await;
    answer.map_err(|n: u8| n + 1)
}

#[dope_fiber::fiber]
async fn size(text: &str) -> usize {
    stand::Count(1).await;
    text.len()
}

#[dope_fiber::fiber]
async fn given(text: String) -> Option<String> {
    match size(&text).await {
        4 => Some(text),
        _ => None,
    }
}

#[test]
fn ends() {
    assert_eq!(run(given(String::from("four")), 2).as_deref(), Some("four"));
}

#[test]
fn nested() {
    let op = dope_fiber::block! {
        let child = dope_fiber::block! { stand::Count(1).await };
        child.await + dope_fiber::block! { stand::Count(1).await }.await
    };
    assert_eq!(run(op, 3), 5);
    assert_eq!(check(Case::Inner, 3), 5);
    assert_eq!(run(local(Err(3)), 1), Err(4));
    assert_eq!(run(local(Ok(())), 2), Ok(2));
}

/// a block at the end of a block is its value
#[test]
fn last() {
    let op = dope_fiber::block! {
        let child = {
            dope_fiber::block! { stand::Count(1).await }
        };
        child.await
    };
    assert_eq!(run(op, 2), 2);
}

/// answers at the `await`
struct Here(u64);

impl dope_fiber::Op for Here {
    type Output = u64;

    fn poll(self: pin::Pin<&mut Self>, _: &mut dope_fiber::Turn<'_>) -> task::Poll<u64> {
        panic!("asked once more")
    }

    fn here(&mut self) -> Option<u64> {
        Some(self.0)
    }
}

/// answers on the first poll if `at` is none
struct Soon {
    value: u64,
    at: Option<stand::Count>,
}

impl dope_fiber::Op for Soon {
    const EAGER: bool = true;

    type Output = u64;

    fn first(&mut self, _: &mut dope_fiber::Turn<'_>) -> Option<task::Poll<u64>> {
        self.at.is_none().then_some(task::Poll::Ready(self.value))
    }

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<u64> {
        let count = self.at.as_mut().expect("asked once more");
        let count = task::ready!(pin::Pin::new(count).poll(turn));
        task::Poll::Ready(self.value + count)
    }
}

#[test]
fn here() {
    let op = dope_fiber::block! { Here(3).await + Here(4).await };
    assert_eq!(run(op, 1), 7);
    let soon = |value, at| Soon { value, at };
    let op = dope_fiber::block! {
        soon(1, None).await * 100 + soon(2, Some(stand::Count(1))).await * 10 + soon(3, None).await
    };
    assert_eq!(run(op, 2), 143);
}

/// items and closures inside a block are left alone
#[test]
fn items() {
    let op = dope_fiber::block! {
        struct Row(u64);
        impl Row {
            async fn read(&self) -> u64 {
                std::future::ready(self.0).await
            }
        }
        async fn plain() -> u64 {
            Row(3).read().await
        }
        macro_rules! sum {
            ($one:expr => $two:expr) => { $one + $two };
        }
        let later = async |n: u64| std::future::ready(n).await;
        #[rustfmt::skip]
        let own = stand::Count(1).await;
        assert_eq!((now(plain()), now(later(4))), (3, 4));
        assert_eq!(stringify!(plain().await), "plain().await");
        sum!(own => 1)
    };
    assert_eq!(run(op, 2), 3);
}

#[dope_fiber::fiber]
async fn twice(n: u64) -> Result<u64, u8> {
    stand::Count(1).await;
    if n == 0 { Err(7) } else { Ok(2 * n) }
}

#[dope_fiber::fiber]
async fn steps(mut n: u64) -> Result<u64, u8> {
    'again: loop {
        match twice(twice(n).await?).await? {
            four if four < twice(5).await? => {
                n = four;
                continue 'again;
            }
            four => return Ok(twice(four).await?),
        }
    }
}

#[test]
fn flow() {
    assert_eq!(run(steps(1), 8), Ok(32));
    assert_eq!(run(steps(0), 2), Err(7));
}

#[dope_fiber::fiber]
async fn exits(n: u64) -> Result<u64, u8> {
    let value = async {
        let inner = async {
            if n == 1 {
                return Ok::<_, u8>(10);
            }
            Ok(twice(n).await?)
        }
        .await?;
        if inner == 10 {
            return Ok(11);
        }
        Ok::<_, u8>(inner)
    }
    .await;
    Ok(value? + 1)
}

#[test]
fn exit() {
    assert_eq!(run(exits(1), 1), Ok(12));
    assert_eq!(run(exits(3), 2), Ok(7));
    assert_eq!(run(exits(0), 2), Err(7));
}

#[dope_fiber::fiber]
async fn rows(__arg0: u64, _: u8) -> Result<impl Iterator<Item = u64>, u8> {
    let __frame = stand::Count(1).await;
    Ok(__arg0..__arg0 + __frame)
}

#[test]
fn hidden() {
    assert!(run(rows(5, 0), 2).expect("rows").eq([5, 6]));
}

struct Guard<'a>(&'a cell::Cell<u32>, u32);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() * 10 + self.1);
    }
}

impl Guard<'_> {
    #[dope_fiber::fiber]
    async fn take(self) {}
}

#[dope_fiber::fiber]
async fn args(mut n: u32, (ref mut first, _): (Guard<'_>, Guard<'_>), _: Guard<'_>) -> u32 {
    n += first.1;
    stand::Count(1).await;
    first.1 += 3;
    assert_eq!(first.0.get(), 0);
    n
}

#[dope_fiber::fiber]
async fn plain(
    one: Guard<'_>,
    two: Guard<'_>,
    (three, _): (Guard<'_>, u8),
    four: Guard<'_>,
) -> u32 {
    stand::Count(1).await;
    one.1 + two.1 + three.1 + four.1
}

#[dope_fiber::fiber]
async fn borrow(text: &str) -> &str {
    stand::Count(1).await;
    text
}

#[test]
fn inputs() {
    let order = cell::Cell::new(0);
    let op = args(4, (Guard(&order, 1), Guard(&order, 2)), Guard(&order, 3));
    assert_eq!(order.get(), 0);
    assert_eq!(run(op, 2), 5);
    assert_eq!(order.replace(0), 342);
    let all = [1, 2, 3, 4].map(|n| Guard(&order, n));
    let [one, two, three, four] = all;
    assert_eq!(run(plain(one, two, (three, 0), four), 2), 10);
    assert_eq!(order.replace(0), 4321);
    let op = Guard(&order, 5).take();
    assert_eq!(order.get(), 0);
    drop(op);
    assert_eq!(order.get(), 5);
    let op = dope_fiber::block! {
        let mut count = 0;
        assert_eq!(borrow(&{ count += 1; String::from("abc") }).await, "abc");
        count
    };
    assert_eq!(run(op, 2), 1);
}

#[dope_fiber::fiber]
async fn large(data: [u8; 4096]) -> u8 {
    stand::Count(1).await;
    data[0]
}

#[dope_fiber::body]
async fn larger(data: [u8; 4096], fiber: &mut dope_fiber::Frame) -> u8 {
    stand::Count(1).await;
    data[0]
}

/// an argument is stored once
#[test]
fn once() {
    let op = large([7; 4096]);
    assert!(size_of_val(&op) < 5000);
    assert_eq!(run(op, 2), 7);
    let op = dope_fiber::Fiber::new(async |fiber| larger([8; 4096], fiber).await);
    assert!(size_of_val(&op) < 5000);
    assert_eq!(run(op, 2), 8);
}

#[test]
fn peak() {
    let one = dope_fiber::block! {
        let data = [1u8; 4096];
        stand::Count(1).await;
        data[0]
    };
    let series = dope_fiber::block! {
        let first = {
            let data = [1u8; 4096];
            stand::Count(1).await;
            data[0]
        };
        let data = [2u8; 4096];
        stand::Count(1).await;
        first + data[0]
    };
    assert!(size_of_val(&series) <= size_of_val(&one) + 64);
    assert_eq!(run(series, 3), 3);
}

#[dope_fiber::fiber]
async fn ready(n: u64) -> Result<u64, time::Elapsed> {
    Ok(n)
}

#[test]
fn words() {
    use dope::timer::Span;
    use dope_fiber::several::Either;
    let op = dope_fiber::block! {
        let a = ready(4).timeout(Span::ms(1));
        assert_eq!((a, ready(5)).try_join().await, Ok((4, 5)));
        assert_eq!((stand::Count(0), stand::Count(0)).join().await, (1, 1));
        assert_eq!(["a", "b"].join("-"), "a-b");
        assert!(matches!(stand::Count(1).select(stand::Count(0)).await,
            Either::Right(n) if n == stand::Count(0).await));
        assert_eq!(format!("{}", stand::Count(1).await), "2");
        assert_eq!(vec![stand::Count(0).await; stand::Count(0).await as usize], [2, 2]);
        vec![stand::Count(0).await, stand::Count(1).await,]
    };
    assert_eq!(run(op, 3), [2, 3]);
}

struct User {
    id: u64,
}

impl User {
    #[dope_fiber::body]
    async fn read(&self, frame: &mut dope_fiber::Frame) -> u64 {
        self.id + stand::Count(1).await
    }
}

#[dope_fiber::body]
async fn sum(n: u64, fiber: &mut dope_fiber::Frame) -> u64 {
    n + stand::Count(1).await
}

#[dope_fiber::body]
async fn call(fiber: &mut dope_fiber::Frame) -> u64 {
    let user = User { id: 5 };
    let n = sum(user.id + 1, fiber).await;
    n + user.read(fiber).await + stand::Count(1).await
}

#[test]
fn frame() {
    assert_eq!(check(Case::Call, 4), 20);
}

struct One;
struct Three;
struct Named;

#[dope_fiber::service]
impl One {
    async fn serve(&mut self, input: u64) -> u64 {
        let __frame = input;
        __frame + stand::Count(1).await
    }
}

#[dope_fiber::service]
impl Three {
    async fn serve(&mut self, a: u64, b: u64, c: u64) -> u64 {
        a + b * 10 + c * 100 + stand::Count(1).await
    }
}

#[dope_fiber::service]
impl Named {
    async fn serve(&mut self, input: u64, ctx: &mut dope_fiber::Frame) -> u64 {
        sum(input, ctx).await + stand::Count(1).await
    }
}

struct List<T>(Vec<T>);

#[dope_fiber::service]
impl<T> List<T> {
    async fn serve(&mut self, item: T) {
        stand::Count(1).await;
        self.0.push(item);
    }
}

struct Far;

#[dope_fiber::service(crate = crate::dope_fiber)]
impl Far {
    async fn serve(&mut self, input: u64) -> u64 {
        input + stand::Count(1).await
    }
}

#[dope_fiber::body(crate = crate::dope_fiber)]
async fn near(fiber: &mut dope_fiber::Frame) -> u64 {
    let child = async move { stand::Count(1).await };
    child.await + stand::Count(1).await
}

#[dope_fiber::fiber(crate = crate::dope_fiber)]
async fn far(first: Result<u64, u8>) -> Result<u64, u8> {
    let child = dope_fiber::block! { stand::Count(1).await };
    let sum = async { Ok::<_, u8>(first? + child.await) }.await?;
    Ok(sum + stand::Count(1).await)
}

#[test]
fn home() {
    assert_eq!(check(Case::Near, 3), 5);
    assert_eq!(check(Case::Far, 2), 9);
    let op = dope_fiber::block! {
        crate = crate::dope_fiber;
        (far(Ok(1)), far(Err(3))).join().await
    };
    assert_eq!(run(op, 3), (Ok(6), Err(3)));
}

#[test]
fn serve() {
    assert_eq!(check(Case::One, 2), 6);
    assert_eq!(check(Case::Three, 2), 323);
    assert_eq!(check(Case::Named, 3), 12);
    assert_eq!(check(Case::List, 2), 7);
}
