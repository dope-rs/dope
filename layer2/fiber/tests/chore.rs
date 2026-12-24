use dope::{queue, timer, wake};
use dope_fiber::{ask, place, resource};
use dope_manifold::{conn, worker};
use dope_sys::ring;
use dope_test::play;
use std::{cell, convert, mem, ops, pin, task};

pub mod lane;
pub mod stand;

#[derive(Default)]
struct Log {
    starts: cell::RefCell<Vec<(u32, timer::Tick)>>,
    ends: cell::RefCell<Vec<Result<u32, u32>>>,
    polls: cell::RefCell<[usize; 7]>,
    drops: cell::RefCell<Vec<u32>>,
}

#[derive(Clone, Copy)]
struct Job<'d>(&'d Log, u32);

struct Ends<'d>(Job<'d>);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        let Job(log, id) = self.0;
        log.drops.borrow_mut().push(id);
    }
}

struct Run<'d>(Ends<'d>, Option<timer::Due>);

impl dope_fiber::Op for Run<'_> {
    type Output = Result<u32, u32>;

    fn poll(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let Ends(Job(log, id)) = self.0;
        assert!(turn.io.ended && turn.io.input.is_empty());
        let mut polls = log.polls.borrow_mut();
        polls[id as usize] += 1;
        let now = turn.now();
        let end = *self.1.get_or_insert_with(|| {
            let mut starts = log.starts.borrow_mut();
            starts.push((id, now));
            match id {
                0 => now.after(timer::Span::ms(if starts.len() == 3 { 1500 } else { 100 })),
                _ => timer::Due::NONE,
            }
        });
        if id == 5 {
            task::Poll::Ready(Err(id))
        } else if matches!(id, 3 | 4)
            || (matches!(id, 1 | 2) && polls[id as usize] == 2)
            || end.is_past(now)
        {
            task::Poll::Ready(Ok(id))
        } else {
            turn.by(end);
            task::Poll::Pending
        }
    }
}

impl place::Make for Job<'_> {
    type Input = Self;
    type Output<'l>
        = Result<u32, u32>
    where
        Self: 'l;

    async fn make<'l>(job: Self, fiber: &'l mut dope_fiber::Frame) -> Result<u32, u32>
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        Run(Ends(job), None).wait(fiber).await
    }
}

impl<'d> place::Show<Job<'d>> for &Log {
    type Out = ();
    fn show<'l>(self, reply: Result<u32, u32>, _: &mut dope_fiber::Turn<'_>)
    where
        Job<'d>: 'l,
    {
        self.ends.borrow_mut().push(reply);
    }
}

struct Sleep;

impl dope_fiber::Service for Sleep {
    type Input = u32;
    type Output = u32;

    async fn serve(&mut self, ms: u32, fiber: &mut dope_fiber::Frame) -> u32 {
        use dope_fiber::Await;
        if ms != 0 {
            use dope_fiber::time::sleep;
            sleep(timer::Span::ms(ms.into())).wait(fiber).await;
        }
        ms + 7
    }
}

impl place::Make for Sleep {
    type Input = ();
    type Output<'l> = u32;

    async fn make<'l>((): (), fiber: &'l mut dope_fiber::Frame) -> u32
    where
        Self: 'l,
    {
        use dope_fiber::Service;
        Sleep.serve(20, fiber).await
    }
}

impl place::Show<Sleep> for &cell::Cell<Option<u32>> {
    type Out = ();
    fn show<'l>(self, reply: u32, _: &mut dope_fiber::Turn<'_>)
    where
        Sleep: 'l,
    {
        self.set(Some(reply));
    }
}

struct Front<'a, C>(C, &'a cell::Cell<Option<u32>>);

impl<'d, C: dope_manifold::chore::Chore<'d, Out = convert::Infallible>>
    dope_manifold::chore::Chore<'d> for Front<'_, C>
{
    type Host = C::Host;
    type Work = C::Work;
    type Out = u32;

    fn turn(
        &mut self,
        work: &mut C::Work,
        host: &mut C::Host,
        now: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<u32, timer::Due> {
        let ops::ControlFlow::Continue(due) = self.0.turn(work, host, now, wake);
        self.1
            .take()
            .map_or(ops::ControlFlow::Continue(due), ops::ControlFlow::Break)
    }
}

struct Stop<'d>(&'d Log);

impl<'d> dope_fiber::Service for Stop<'d> {
    type Input = play::Net;
    type Output = Result<u32, u32>;

    async fn serve(&mut self, net: play::Net, fiber: &mut dope_fiber::Frame) -> Self::Output {
        use dope_fiber::Await;
        net.at(1).done(play::What::Poll);
        Run(Ends(Job(self.0, 6)), None).wait(fiber).await
    }
}

#[derive(Clone)]
struct Push<'d> {
    line: &'d resource::chore::Line<'d, Job<'d>>,
    log: &'d Log,
    ids: ops::RangeInclusive<u32>,
}

impl place::Make for Push<'_> {
    type Input = Self;
    type Output<'l>
        = Self
    where
        Self: 'l;

    async fn make<'l>(input: Self, _: &'l mut dope_fiber::Frame) -> Self
    where
        Self: 'l,
    {
        input
    }
}

impl<'d> place::Show<Push<'d>> for &cell::Cell<bool> {
    type Out = ();

    fn show<'l>(self, Push { line, log, ids }: Push<'d>, turn: &mut dope_fiber::Turn<'_>)
    where
        Push<'d>: 'l,
    {
        for id in ids {
            line.vacant(turn).expect("vacant").push(Job(log, id));
        }
        self.set(line.vacant(turn).is_none());
    }
}

const SPAN: timer::Span = timer::Span::ms(1000);

type Line<'d> = resource::chore::Line<'d, Job<'d>>;
type Host<'d> = stand::Host<'d, ()>;

struct Stock {
    lease: dope_fiber::Lease,
    log: Log,
}

impl dope_test::Stock for Stock {
    type Bed<'d> = mem::MaybeUninit<Line<'d>>;
}

fn open(test: impl FnOnce(dope_test::Site<'_, '_, Stock, play::Engine>, play::Net)) {
    let stock = Stock {
        lease: dope_fiber::Lease::take().expect("lease"),
        log: Log::default(),
    };
    stand::open(stock, test);
}

/// a job every second
type Second<'d> =
    resource::chore::Every<'d, Host<'d>, Job<'d>, &'d Log, (), { <Job as place::Make>::SIZE }>;

#[test]
fn front() {
    open(|site, _net| {
        let mut host = stand::Host(dope_fiber::Gate::open(&mut site.store.lease), ());
        let result = cell::Cell::new(None);
        let sleep =
            resource::chore::Every::<_, Sleep, _, (), { <Sleep as place::Make>::SIZE }>::new(
                SPAN,
                (),
                &result,
            );
        let mut front = dope_manifold::chore::Chores::new(Front(sleep, &result), &mut host);
        let kinds = dope_manifold::chore::Team::<Second<'_>, 0>::new([], &mut host);
        let mut work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let now = dope_test::Clock::tick(0);
        let due = now.until(timer::Span::ms(21));
        let step = work.step(now, &mut front);
        assert_eq!(step, Ok(ops::ControlFlow::Continue(due)));
        let step = work.step(dope_test::Clock::tick(21), &mut front);
        assert_eq!(step, Ok(ops::ControlFlow::Break(27)));
        assert_eq!(
            resource::chore::Program::<()>::run(&mut Sleep, 0, &mut work),
            Ok(7)
        );
    });
}

type Alone<'r, 'd> = play::Lab<'r, 'd, dope_manifold::chore::Chores<'d, Second<'d>>>;

/// one job on a worker
fn alone(id: u32, test: impl for<'d> FnOnce(Alone<'_, 'd>, &'d Log)) {
    open(|site, net| {
        let Stock { lease, log } = site.store;
        let log = &*log;
        let mut host = stand::Host(dope_fiber::Gate::open(lease), ());
        let kinds =
            dope_manifold::chore::Chores::new(Second::new(SPAN, Job(log, id), log), &mut host);
        let work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let now = stand::ZERO;
        test(play::Lab { work, net, now }, log);
    });
}

#[test]
fn grid() {
    alone(0, |mut lab, log| {
        for (start, next) in [
            (0, 101),
            (101, 1001),
            (1001, 1102),
            (1102, 2001),
            (2001, 3502),
            (3502, 4001),
            (4001, 4102),
        ] {
            lab.time(start);
            assert_eq!(lab.pass(), timer::Span::ms(next - start));
        }
        let starts = [0, 1001, 2001, 4001].map(|ms| (0, dope_test::Clock::tick(ms)));
        assert_eq!(*log.starts.borrow(), starts);
    });
}

#[test]
fn reports() {
    alone(5, |mut lab, log| {
        for start in [0, 1001] {
            lab.time(start);
            lab.pass();
        }
        assert_eq!(*log.ends.borrow(), [Err(5), Err(5)]);
        lab.work.bell.wake(0).wake();
        lab.time(3_000_000_123);
        assert_eq!(lab.pass(), timer::Span::ms(878));
        assert_eq!(log.starts.borrow().len(), 3);
    });
}

type Hand<'d> =
    resource::chore::Hand<'d, Host<'d>, Job<'d>, &'d Log, (), { <Job as place::Make>::SIZE }>;
type Crew<'d> = dope_manifold::chore::Team<'d, Hand<'d>, 2>;

/// two hands on a line of three places
fn hands<'d>(
    bed: &'d mut mem::MaybeUninit<Line<'d>>,
    log: &'d Log,
    host: &mut Host<'d>,
) -> (&'d Line<'d>, Crew<'d>) {
    let line = &*bed.write(Line::new(&host.0, 3));
    let hands = [(); 2].map(|()| Hand::new(line, log));
    (line, Crew::new(hands, host))
}

impl<'d> Push<'d> {
    /// pushes all of them, `Break` if the line is full
    fn run(self, host: &mut Host<'d>, bell: &'d wake::Bell) -> ops::ControlFlow<()> {
        use dope_manifold::chore::Front;
        let full = cell::Cell::new(false);
        let push = resource::chore::Every::<_, Self, _, (), { <Push as place::Make>::SIZE }>::new(
            SPAN, self, &full,
        );
        let mut front = dope_manifold::chore::Chores::new(push, host);
        let ops::ControlFlow::Continue(()) =
            front.run(dope_test::Clock::tick(0), host, bell, 9.into());
        match full.get() {
            true => ops::ControlFlow::Break(()),
            false => ops::ControlFlow::Continue(()),
        }
    }
}

/// a crew on a worker, with its line
fn crew(test: impl for<'d> FnOnce(play::Lab<'_, 'd, Crew<'d>>, &'d Log, &'d Line<'d>)) {
    open(|site, net| {
        let Stock { lease, log } = site.store;
        let log = &*log;
        let mut host = stand::Host(dope_fiber::Gate::open(lease), ());
        let (line, kinds) = hands(site.bed, log, &mut host);
        let work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let now = stand::ZERO;
        test(play::Lab { work, net, now }, log, line);
    });
}

#[test]
fn rests() {
    crew(|mut lab, log, line| {
        use dope_test::Ear;
        lab.pass();
        let bell = lab.work.bell;
        let ids = 3..=3;
        let full = Push { line, log, ids }.run(&mut lab.work.host, bell);
        assert_eq!(full, ops::ControlFlow::Continue(()));
        let ear = Ear(bell);
        assert_ne!(ear.is_rung(0), ear.is_rung(1));
        lab.time(1);
        lab.pass();
        assert_eq!(*log.starts.borrow(), [(3, dope_test::Clock::tick(1))]);
    });
}

#[test]
fn next() {
    crew(|mut lab, log, line| {
        let bell = lab.work.bell;
        let ids = 1..=2;
        let full = Push { line, log, ids }.run(&mut lab.work.host, bell);
        assert_eq!(full, ops::ControlFlow::Continue(()));
        lab.pass();
        let ids = 3..=5;
        let full = Push { line, log, ids }.run(&mut lab.work.host, bell);
        assert_eq!(full, ops::ControlFlow::Break(()));
        assert!(bell.is_empty());
        bell.wake(0).wake();
        lab.time(1);
        lab.pass();
        assert_eq!(log.polls.borrow()[2], 1);
        bell.wake(1).wake();
        lab.time(2);
        lab.pass();
        let starts = [(1, 0), (2, 0), (3, 1), (4, 2), (5, 2)];
        assert_eq!(
            *log.starts.borrow(),
            starts.map(|(id, ms)| (id, dope_test::Clock::tick(ms)))
        );
        assert_eq!(*log.polls.borrow(), [0, 2, 2, 1, 1, 1, 0]);
    });
}

#[test]
fn drops() {
    open(|site, net| {
        use dope_manifold::worker::Stopped;
        use std::io::pipe;
        let Stock { lease, log } = site.store;
        let log = &*log;
        let mut host = stand::Host(dope_fiber::Gate::open(lease), ());
        let (line, crew) = hands(site.bed, log, &mut host);
        let ids = 1..=2;
        let full = Push { line, log, ids }.run(&mut host, site.bell);
        assert_eq!(full, ops::ControlFlow::Continue(()));
        let second = Second::new(SPAN, Job(log, 0), log);
        let kinds = (crew, dope_manifold::chore::Chores::new(second, &mut host));
        let mut work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let (end, _open) = pipe().expect("pipe");
        work.watch(end).expect("watch");
        work.ring.enter(dope_test::Clock::tick(0), timer::Due::PAST);
        let end = resource::chore::Program::<()>::run(&mut Stop(log), net, &mut work);
        assert_eq!(end, Err(Stopped));
        assert_eq!(*log.drops.borrow(), [6]);
        drop(work);
        log.drops.borrow_mut().sort_unstable();
        assert_eq!(*log.drops.borrow(), [0, 1, 2, 6]);
    });
}

struct Pools {
    lease: dope_fiber::Lease,
    log: Log,
    rooms: [conn::Rooms; 2],
}

type Left = worker::After<worker::Zero, Lanes>;
type Asked<'d> = conn::Conns<'d, lane::Link<'d, lane::Users, ()>, Left>;
type Right<'d> = worker::After<Left, Asked<'d>>;

impl dope_test::Stock for Pools {
    type Bed<'d> = (
        mem::MaybeUninit<(
            ask::Port<'d, lane::Users>,
            ask::Port<'d, lane::Posts>,
            ask::Port<'d, lane::Feed>,
        )>,
        (
            conn::Bed<'d, lane::Link<'d, lane::Users, ()>, Left>,
            conn::Bed<'d, lane::Link<'d, lane::Posts, ()>, Right<'d>>,
        ),
    );
}

/// a program that asks two pools, optionally after a timeout
fn asks(late: bool) {
    use crate::lane::rooms;
    let stock = Pools {
        lease: dope_fiber::Lease::take().expect("lease"),
        log: Log::default(),
        rooms: [rooms::<()>(), rooms::<()>()],
    };
    stand::open(stock, |site, net| {
        use crate::lane::{Place, rows, salt};
        use dope_manifold::desk::Desk;
        type Asks<'d> = ([Place<'d, lane::Users>; 1], [Place<'d, lane::Posts>; 1]);
        let Pools {
            lease,
            log,
            rooms: [first, second],
        } = site.store;
        let (ports, (one, two)) = site.bed;
        let gate = dope_fiber::Gate::open(lease);
        let (left, rest) = site.seed.split();
        let (right, last) = rest.split();
        let (users, left) = Desk::open(left, 1, salt(), ());
        let (posts, right) = Desk::open(right, 1, salt(), ());
        let (feed, _) = Desk::open(last, 1, salt(), ());
        let (users, posts, feed) = ports.write((
            ask::Port::new(&gate, users),
            ask::Port::new(&gate, posts),
            ask::Port::new(&gate, feed),
        ));
        let mut host = lane::Host {
            test: (),
            gate,
            users,
            posts,
            feed,
        };
        let lanes = Lanes {
            net,
            late,
            open: false,
            left: 100_000,
        };
        let kinds = (
            lanes,
            (
                rows(site.ring, first, one, &mut host, left),
                rows(site.ring, second, two, &mut host, right),
            ),
        );
        let mut work = worker::Worker {
            ring: site.ring,
            bell: site.bell,
            kinds,
            host,
        };
        let ports = (users.handle(0), posts.handle(1));
        let end = if late {
            resource::chore::Program::<Asks>::run(&mut Again, ports, &mut work)
        } else {
            resource::chore::Program::<Asks>::run(&mut Both(log), ports, &mut work)
        };
        assert_eq!(end, Ok(7));
        let drops: &[u32] = if late { &[] } else { &[7] };
        assert_eq!(*log.drops.borrow(), drops);
    });
}

#[test]
fn pools() {
    asks(false);
}

#[test]
fn late() {
    asks(true);
}

struct Lanes {
    net: play::Net,
    late: bool,
    open: bool,
    left: u32,
}

impl worker::Wide for Lanes {
    type Own = Self;
    const WIDTH: u8 = 0;
    const BELLS: wake::Size = wake::Size::of(1, 0);
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<'d> worker::Kinds<'d, worker::Zero> for Lanes {
    type Host = lane::Host<'d, ()>;

    fn call<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        bell.wake(0).wake();
    }

    fn wake<K: ring::raw::Kernel>(
        &mut self,
        _: timer::Tick,
        _: &mut Self::Host,
        _: &mut queue::Ring<'d, K>,
        bell: &'d wake::Bell,
    ) {
        if bell.next().is_ok() {
            self.left = self.left.checked_sub(1).expect("a program that goes on");
            for (slot, n) in [(1, 3), (2, 4), (1, 5)] {
                if self.net.at(slot).is_flying(play::What::Connect) {
                    self.net.at(slot).done(play::What::Connect);
                } else if self.net.at(slot).is_flying(play::What::Send) {
                    let sent = self.net.at(slot).sent(usize::MAX);
                    if sent == [5, 0] {
                        assert!(self.late);
                        self.open = true;
                    } else if self.open && slot == 1 {
                        let frame = lane::frame(&[5, n], &[(1, Some(5)), (1, Some(n))]);
                        self.net.at(slot).bytes(&frame);
                    } else {
                        assert_eq!(sent, [n, 0]);
                        self.net.at(slot).bytes(&lane::frame(&[n], &[(1, Some(n))]));
                    }
                    break;
                }
            }
        }
    }
}

struct Both<'d>(&'d Log);

type Handles = (ask::Handle<lane::Users>, ask::Handle<lane::Posts>);

struct Hold<'a, 'd, F> {
    body: pin::Pin<Box<F>>,
    bytes: Option<(&'a [u8], &'a [u8])>,
    log: &'d Log,
}

impl<'a, F: Future<Output = Result<(&'a [u8], &'a [u8]), lane::Bad>>> Future for Hold<'a, '_, F> {
    type Output = u8;

    fn poll(mut self: pin::Pin<&mut Self>, cx: &mut task::Context<'_>) -> task::Poll<u8> {
        use std::task::ready;
        let pair = ready!(self.body.as_mut().poll(cx)).expect("answers");
        self.bytes = Some(pair);
        task::Poll::Ready(pair.0[0] + pair.1[0])
    }
}

impl<F> Drop for Hold<'_, '_, F> {
    fn drop(&mut self) {
        if let Some((a, b)) = self.bytes {
            self.log.drops.borrow_mut().push(u32::from(a[0] + b[0]));
        }
    }
}

impl dope_fiber::Service for Both<'_> {
    type Input = Handles;
    type Output = u8;

    fn serve(
        &mut self,
        (users, posts): Handles,
        fiber: &mut dope_fiber::Frame,
    ) -> impl Future<Output = u8> {
        use dope_fiber::{Await, several::TryJoin};
        let pair = (users.ask(3, lane::Bytes), posts.ask(4, lane::Bytes));
        Hold {
            body: Box::pin(pair.try_join().wait(fiber)),
            bytes: None,
            log: self.0,
        }
    }
}

struct Again;

impl dope_fiber::Service for Again {
    type Input = Handles;
    type Output = u8;

    async fn serve(&mut self, (users, posts): Handles, fiber: &mut dope_fiber::Frame) -> u8 {
        use dope_fiber::{Await, several::TryJoin};
        let late = users.ask(5, lane::Bytes).timeout(timer::Span::ms(1));
        assert!(late.wait(fiber).await.is_err());
        let pair = (users.ask(3, lane::Bytes), posts.ask(4, lane::Bytes));
        let (user, post) = pair.try_join().wait(fiber).await.expect("answers");
        user[0] + post[0]
    }
}
