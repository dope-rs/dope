use dope_fiber::place;
use std::{cell, marker, pin, task};

pub mod stand;

struct Text<'d>(marker::PhantomData<&'d str>);

impl<'d> place::Make for Text<'d> {
    type Input = (&'d str, String);
    type Output<'l>
        = String
    where
        Self: 'l;

    async fn make<'l>((tail, mut word): Self::Input, fiber: &'l mut dope_fiber::Frame) -> String
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        stand::Count(1).wait(fiber).await;
        word.push_str(tail);
        word
    }
}

struct Add;

async fn add((a, b): (u32, u32), fiber: &mut dope_fiber::Frame) -> u32 {
    use dope_fiber::Await;
    stand::Count(1).wait(fiber).await;
    a + b
}

impl place::Make for Add {
    type Input = (u32, u32);
    type Output<'l> = u32;

    fn make<'l>(pair: Self::Input, fiber: &'l mut dope_fiber::Frame) -> impl Future<Output = u32>
    where
        Self: 'l,
    {
        add(pair, fiber)
    }
}

struct Read;

fn poll<M: place::Make, T, const N: usize>(
    cell: pin::Pin<&mut place::Cell<'_, M, N>>,
) -> task::Poll<T>
where
    Read: place::Show<M, Out = T>,
{
    stand::turn(stand::ZERO, |turn| cell.poll(turn, Read))
}

impl<'d> place::Show<Text<'d>> for Read {
    type Out = String;

    fn show<'l>(self, reply: String, _: &mut dope_fiber::Turn<'_>) -> String
    where
        Text<'d>: 'l,
    {
        reply
    }
}

impl place::Show<Add> for Read {
    type Out = u32;

    fn show<'l>(self, reply: u32, _: &mut dope_fiber::Turn<'_>) -> u32
    where
        Add: 'l,
    {
        reply
    }
}

#[pin_project::pin_project(project = Route)]
enum Job<'d> {
    Blank,
    One(#[pin] place::Cell<'d, Text<'d>, { <Text as place::Make>::SIZE }>),
    Two(#[pin] place::Cell<'d, Add, { <Add as place::Make>::SIZE }>),
}

#[test]
fn routes() {
    let tail = String::from("end");
    let mut job = pin::pin!(Job::Blank);
    for n in 1..=3 {
        job.set(Job::One(place::Cell::default()));
        let Route::One(mut one) = job.as_mut().project() else {
            panic!("one")
        };
        one.as_mut().begin((tail.as_str(), String::from("week")));
        assert!(poll(one.as_mut()).is_pending());
        assert_eq!(poll(one), task::Poll::Ready(String::from("weekend")));
        job.set(Job::Two(place::Cell::default()));
        let Route::Two(mut two) = job.as_mut().project() else {
            panic!("two")
        };
        two.as_mut().begin((n, 5));
        assert!(poll(two.as_mut()).is_pending());
        assert_eq!(poll(two), task::Poll::Ready(n + 5));
    }
}

struct Value<'d>(stand::Mark<'d>);

impl place::Make for Value<'_> {
    type Input = Self;
    type Output<'l>
        = Self
    where
        Self: 'l;

    async fn make<'l>(value: Self, fiber: &'l mut dope_fiber::Frame) -> Self
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        stand::Count(1).wait(fiber).await;
        value
    }
}

impl<'d> place::Show<Value<'d>> for Read {
    type Out = ();

    fn show<'l>(self, reply: Value<'d>, _: &mut dope_fiber::Turn<'_>)
    where
        Value<'d>: 'l,
    {
        assert_eq!(reply.0.0.get(), 0);
    }
}

struct Hand<'d>(stand::Mark<'d>);

impl<'d> Future for Hand<'d> {
    type Output = &'d cell::Cell<u32>;

    fn poll(self: pin::Pin<&mut Self>, _: &mut task::Context<'_>) -> task::Poll<Self::Output> {
        task::Poll::Ready(self.0.0)
    }
}

impl<'d> place::Make for Hand<'d> {
    type Input = Self;
    type Output<'l>
        = &'d cell::Cell<u32>
    where
        Self: 'l;

    fn make<'l>(
        hand: Self,
        _: &'l mut dope_fiber::Frame,
    ) -> impl Future<Output = &'d cell::Cell<u32>>
    where
        Self: 'l,
    {
        hand
    }
}

impl<'d> place::Show<Hand<'d>> for Read {
    type Out = u32;

    fn show<'l>(self, count: &'d cell::Cell<u32>, _: &mut dope_fiber::Turn<'_>) -> u32
    where
        Hand<'d>: 'l,
    {
        count.get()
    }
}

#[test]
fn drops() {
    for polls in 0..=2 {
        let count = cell::Cell::new(0);
        {
            let mut job =
                pin::pin!(place::Cell::<Value, { <Value as place::Make>::SIZE }>::default());
            job.as_mut().begin(Value(stand::Mark(&count)));
            for i in 0..polls {
                let want = if i == 0 {
                    task::Poll::Pending
                } else {
                    task::Poll::Ready(())
                };
                assert_eq!(poll(job.as_mut()), want);
            }
            assert_eq!(count.get(), u32::from(polls == 2));
        }
        assert_eq!(count.get(), 1, "after {polls} polls");
    }
    let count = cell::Cell::new(0);
    {
        let mut job = pin::pin!(place::Cell::<Hand, { <Hand as place::Make>::SIZE }>::default());
        job.as_mut().begin(Hand(stand::Mark(&count)));
        assert_eq!(poll(job), task::Poll::Ready(1));
    }
    assert_eq!(count.get(), 1);
}

/// `first` drops the fiber that was there
#[test]
fn first() {
    let counts = [0, 0].map(cell::Cell::new);
    let mut job = pin::pin!(place::Cell::<Value, { <Value as place::Make>::SIZE }>::default());
    for count in &counts {
        let value = Value(stand::Mark(count));
        let said = stand::turn(stand::ZERO, |turn| job.as_mut().first(value, turn, Read));
        assert!(said.is_pending());
        assert_eq!(count.get(), 0);
    }
    assert_eq!(counts[0].get(), 1);
    assert_eq!(poll(job), task::Poll::Ready(()));
    assert_eq!(counts[1].get(), 1);
    let count = cell::Cell::new(0);
    let job = pin::pin!(place::Cell::<Hand, { <Hand as place::Make>::SIZE }>::default());
    let hand = Hand(stand::Mark(&count));
    let said = stand::turn(stand::ZERO, |turn| job.first(hand, turn, Read));
    assert_eq!(said, task::Poll::Ready(1));
}

struct Array;

impl place::Make for Array {
    type Input = u8;
    type Output<'l> = u32;

    async fn make<'l>(n: u8, fiber: &'l mut dope_fiber::Frame) -> u32
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let mut data = [n; 2048];
        let loan = &mut data;
        stand::Count(1).wait(fiber).await;
        loan[0] += 1;
        u32::from(data[0])
    }
}

impl place::Show<Array> for Read {
    type Out = u32;

    fn show<'l>(self, reply: u32, _: &mut dope_fiber::Turn<'_>) -> u32
    where
        Array: 'l,
    {
        reply
    }
}

#[test]
fn myself() {
    let mut job = pin::pin!(place::Cell::<Array, { <Array as place::Make>::SIZE }>::default());
    job.as_mut().begin(5);
    assert!(poll(job.as_mut()).is_pending());
    assert!(size_of_val(&*job) >= 2048);
    assert_eq!(poll(job), task::Poll::Ready(6));
}

struct Window(Box<[u8]>);

struct Peek<'d>(&'d cell::RefCell<Window>, bool);

impl dope_fiber::Await for Peek<'_> {
    type Output<'l> = usize;

    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        _: &mut dope_fiber::Turn<'_>,
        _: dope_fiber::Loan<'l>,
    ) -> task::Poll<usize> {
        if self.1 {
            task::Poll::Ready(self.0.borrow().0.len())
        } else {
            self.1 = true;
            task::Poll::Pending
        }
    }
}

struct Lends<'d>(marker::PhantomData<&'d Window>);

impl<'d> place::Make for Lends<'d> {
    type Input = &'d cell::RefCell<Window>;
    type Output<'l>
        = (usize, cell::Ref<'l, Window>)
    where
        Self: 'l;

    async fn make<'l>(
        window: Self::Input,
        fiber: &'l mut dope_fiber::Frame,
    ) -> (usize, cell::Ref<'l, Window>)
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let len = Peek(window, false).wait(fiber).await;
        (len, window.borrow())
    }
}

impl<'d> place::Show<Lends<'d>> for Read {
    type Out = Vec<u8>;

    fn show<'l>(
        self,
        (len, window): (usize, cell::Ref<'l, Window>),
        _: &mut dope_fiber::Turn<'_>,
    ) -> Vec<u8>
    where
        Lends<'d>: 'l,
    {
        window.0[..len].to_vec()
    }
}

#[test]
fn lends() {
    let window = cell::RefCell::new(Window(Box::from(*b"row")));
    let mut job = pin::pin!(place::Cell::<Lends, { <Lends as place::Make>::SIZE }>::default());
    job.as_mut().begin(&window);
    assert!(poll(job.as_mut()).is_pending());
    window.borrow_mut().0[0] = b'n';
    assert_eq!(poll(job), task::Poll::Ready(b"now".to_vec()));
    window.borrow_mut().0[0] = b'x';
}

enum Case {
    Both,
    Nested,
}

async fn sum(n: u64, fiber: &mut dope_fiber::Frame) -> u64 {
    use dope_fiber::Await;
    n + stand::Count(1).wait(fiber).await
}

fn one() -> impl dope_fiber::Op<Output = u64> {
    use dope_fiber::Await;
    dope_fiber::Fiber::new(async |fiber| stand::Count(1).wait(fiber).await)
}

impl place::Make for Case {
    type Input = Self;
    type Output<'l> = u64;

    async fn make<'l>(case: Self, fiber: &'l mut dope_fiber::Frame) -> u64
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        match case {
            Self::Both => {
                let a = stand::Count(1).wait(fiber).await;
                let b = stand::Count(1).wait(fiber).await;
                a + b + one().wait(fiber).await
            }
            Self::Nested => sum(1, fiber).await + stand::Count(1).wait(fiber).await,
        }
    }
}

impl place::Show<Case> for Read {
    type Out = u64;

    fn show<'l>(self, reply: u64, _: &mut dope_fiber::Turn<'_>) -> u64
    where
        Case: 'l,
    {
        reply
    }
}

#[test]
fn both() {
    use dope_fiber::{Await, Op};
    let mut cell = pin::pin!(place::Cell::<Case, { <Case as place::Make>::SIZE }>::default());
    cell.as_mut().begin(Case::Both);
    let mut body = pin::pin!(dope_fiber::Fiber::new(async |fiber| {
        let a = stand::Count(1).wait(fiber).await;
        let b = stand::Count(1).wait(fiber).await;
        a + b + one().wait(fiber).await
    }));
    for at in 1..=4 {
        let want = if at == 4 {
            task::Poll::Ready(9)
        } else {
            task::Poll::Pending
        };
        stand::turn(dope_test::Clock::at(at), |turn| {
            assert_eq!(body.as_mut().poll(turn), want);
            assert_eq!(cell.as_mut().poll(turn, Read), want);
        });
    }
}

#[test]
fn nested() {
    let mut cell = pin::pin!(place::Cell::<Case, { <Case as place::Make>::SIZE }>::default());
    cell.as_mut().begin(Case::Nested);
    for want in [
        task::Poll::Pending,
        task::Poll::Pending,
        task::Poll::Ready(7),
    ] {
        let got = stand::turn(dope_test::Clock::at(3), |turn| {
            cell.as_mut().poll(turn, Read)
        });
        assert_eq!(got, want);
    }
}

struct Measure;

impl place::Make for Measure {
    type Input = ();
    type Output<'l> = ();

    fn make<'l>((): (), fiber: &'l mut dope_fiber::Frame) -> impl Future<Output = ()>
    where
        Self: 'l,
    {
        use std::future::ready;
        assert_eq!(<Add as place::Make>::SIZE, size_of_val(&add((1, 2), fiber)));
        ready(())
    }
}

#[test]
fn sizes() {
    pin::pin!(place::Cell::<Measure, { <Measure as place::Make>::SIZE }>::default()).begin(());
    const N: usize = <Add as place::Make>::SIZE;
    assert_eq!(
        size_of::<place::Cell<Add, N>>(),
        (N + 1).next_multiple_of(16)
    );
}
