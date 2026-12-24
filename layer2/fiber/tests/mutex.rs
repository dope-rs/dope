use dope::timer;
use dope_fiber::{ask, mutex, place};
use dope_manifold::desk;
use std::{cell, mem};

pub mod lane;
pub mod stand;

struct Ports<'d> {
    lock: &'d mutex::Port<'d, Box<u8>>,
    pool: &'d ask::Port<'d, lane::Posts>,
}

type Host<'d> = stand::Host<'d, Ports<'d>>;

impl<'d> ask::Ports<'d, mutex::Port<'d, Box<u8>>> for Host<'d> {
    fn port(&self) -> &'d mutex::Port<'d, Box<u8>> {
        self.1.lock
    }
}

impl<'d> desk::Lend<'d, lane::Posts> for Host<'d> {
    fn desk(&mut self) -> &mut desk::Desk<'d, lane::Posts> {
        self.1.pool.desk(&mut self.0)
    }
}

impl<'d> ask::Ports<'d, ask::Port<'d, lane::Posts>> for Host<'d> {
    fn port(&self) -> &'d ask::Port<'d, lane::Posts> {
        self.1.pool
    }
}

#[derive(Default)]
struct State {
    busy: cell::Cell<bool>,
    held: cell::RefCell<Vec<mutex::Guard<Box<u8>>>>,
}

#[derive(Clone, Copy)]
enum Act {
    Again,
    Hold,
    Give,
    Wait,
    Gone,
    Race,
    Limit,
    Twice,
    Old(mutex::Handle<Box<u8>>),
    Take,
}

#[derive(Clone, Copy)]
struct Job<'d> {
    act: Act,
    id: u8,
    log: &'d State,
    lock: mutex::Handle<Box<u8>>,
    wrong: mutex::Handle<Box<u8>>,
}

impl place::Make for Job<'_> {
    type Input = Self;
    type Output<'l>
        = u8
    where
        Self: 'l;

    async fn make<'l>(job: Self, fiber: &'l mut dope_fiber::Frame) -> u8
    where
        Self: 'l,
    {
        use dope_fiber::{Await, Op, ask::Full, time::sleep};
        let Self {
            act,
            id,
            log,
            lock,
            wrong,
        } = job;
        let span = timer::Span::ms(1);
        match act {
            Act::Gone => {
                use dope_fiber::Fiber;
                let child = Fiber::new(async move |fiber| lock.lock().wait(fiber).await);
                assert!(child.now_or_never().wait(fiber).await.is_none());
            }
            Act::Race => {
                let race = lock.lock().race(wrong.lock());
                assert!(matches!(race.wait(fiber).await, Err(Full(0))));
            }
            Act::Limit | Act::Twice => {
                use dope_fiber::several::Either;
                let held = if matches!(act, Act::Twice) {
                    Some(lock.lock().wait(fiber).await.expect("first"))
                } else {
                    None
                };
                let race = lock.lock().select(sleep(span));
                assert!(matches!(race.wait(fiber).await, Either::Right(())));
                drop(held);
            }
            Act::Again => {
                **lock.lock().wait(fiber).await.expect("first") = 9;
                assert_eq!(**lock.lock().wait(fiber).await.expect("second"), 9);
            }
            Act::Hold => {
                let guard = lock.lock().wait(fiber).await.expect("hold");
                log.held.borrow_mut().push(guard);
            }
            Act::Give => drop(log.held.borrow_mut().pop().expect("moved")),
            Act::Old(old) => {
                for stale in [old, wrong] {
                    assert!(matches!(stale.lock().wait(fiber).await, Err(Full(0))));
                }
            }
            Act::Wait | Act::Take => {
                let mut guard = lock.lock().wait(fiber).await.expect("turn");
                assert!(!log.busy.replace(true));
                **guard = id;
                if matches!(act, Act::Wait) {
                    sleep(span).wait(fiber).await;
                    sleep(span).wait(fiber).await;
                }
                assert_eq!(**guard, id);
                log.busy.set(false);
            }
        }
        id
    }
}

impl<'d> place::Show<Job<'d>> for &stand::Log<State> {
    type Out = ();

    fn show<'l>(self, id: u8, _: &mut dope_fiber::Turn<'_>)
    where
        Job<'d>: 'l,
    {
        self.done(id);
    }
}

struct Stock<'a>(dope_fiber::Lease, &'a stand::Log<State>);

impl dope_test::Stock for Stock<'_> {
    type Bed<'d>
        = mem::MaybeUninit<(mutex::Port<'d, Box<u8>>, ask::Port<'d, lane::Posts>)>
    where
        Self: 'd;
}

fn run(
    log: &stand::Log<State>,
    acts: &[Act],
    passes: usize,
    give: usize,
) -> mutex::Handle<Box<u8>> {
    use crate::stand::open;
    let stock = Stock(dope_fiber::Lease::take().expect("lease"), log);
    open(stock, |site, net| {
        use crate::{lane::salt, stand::ZERO};
        use dope_fiber::{Gate, mutex::Keeper};
        use dope_manifold::{chore::Team, worker::Worker};
        use dope_test::play::Lab;
        let Stock(lease, log) = site.store;
        let log = *log;
        let gate = Gate::open(lease);
        let (pool, _) = desk::Desk::open(site.seed, 1, salt(), ());
        let (lock, pool) = site.bed.write((
            mutex::Port::new(&gate, Box::new(0)),
            ask::Port::new(&gate, pool),
        ));
        let mut host = stand::Host(gate, Ports { lock, pool });
        let rows = acts.iter().enumerate().map(|(id, &act)| {
            use crate::lane::Place;
            use dope_fiber::resource::chore::Every;
            use dope_manifold::keep::Plain;
            let job = Job {
                act,
                id: id as u8,
                log: &log.state,
                lock: lock.handle(0),
                wrong: lock.handle(1),
            };
            Every::<
                _,
                Job,
                _,
                (Plain<mutex::Place<Box<u8>, ()>>, [Place<lane::Posts>; 0]),
                { <Job as place::Make>::SIZE },
            >::new(timer::Span::NEVER, job, log)
        });
        let team = Team::<_, 6>::new(rows, &mut host);
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: (Keeper::<Box<u8>, _, ()>::NEW, team),
            host,
        };
        let mut lab = Lab {
            work,
            net,
            now: ZERO,
        };
        for pass in 1..=passes {
            log.pass(pass, &mut lab);
            if pass == give {
                drop(log.state.held.borrow_mut().pop().expect("outside"));
            }
        }
        lock.handle(0)
    })
}

#[test]
fn alone() {
    let log = stand::Log::default();
    run(&log, &[Act::Again], 1, 0);
    assert_eq!(*log.got.borrow(), [(0, 1)]);
    assert_eq!(*log.rest.borrow(), [timer::Span::NEVER]);
}

#[test]
fn line() {
    let log = stand::Log::default();
    run(&log, &[Act::Wait; 5], 15, 0);
    assert_eq!(
        *log.got.borrow(),
        [(0, 3), (1, 6), (2, 9), (3, 12), (4, 15)]
    );
    assert_eq!(log.rest.borrow()[2], timer::Span::ZERO);
}

/// a waiter that leaves takes its place with it: no pass is spent on it
#[test]
fn gone() {
    let log = stand::Log::default();
    run(
        &log,
        &[
            Act::Hold,
            Act::Take,
            Act::Gone,
            Act::Race,
            Act::Take,
            Act::Take,
        ],
        6,
        1,
    );
    assert_eq!(
        *log.got.borrow(),
        [(0, 1), (2, 1), (3, 1), (1, 2), (4, 3), (5, 4)]
    );
    assert_eq!(
        log.rest.borrow()[2..4],
        [timer::Span::ZERO, timer::Span::NEVER]
    );
}

#[test]
fn limit() {
    let log = stand::Log::default();
    run(&log, &[Act::Hold, Act::Limit, Act::Take], 4, 2);
    assert_eq!(*log.got.borrow(), [(0, 1), (1, 2), (2, 3)]);
}

#[test]
fn moved() {
    let log = stand::Log::default();
    run(&log, &[Act::Hold, Act::Hold, Act::Give, Act::Take], 3, 2);
    assert_eq!(*log.got.borrow(), [(0, 1), (2, 1), (1, 2), (3, 3)]);
    assert_eq!(
        *log.rest.borrow(),
        [timer::Span::ZERO, timer::Span::NEVER, timer::Span::NEVER]
    );
}

#[test]
fn over() {
    let log = stand::Log::default();
    let old = run(&log, &[Act::Hold], 1, 0);
    let guard = log.state.held.borrow_mut().pop().expect("alive");
    assert_eq!(**guard, 0);
    drop(guard);
    let next = stand::Log::default();
    run(&next, &[Act::Old(old)], 1, 0);
    assert_eq!(*next.got.borrow(), [(0, 1)]);
}

#[test]
fn twice() {
    let log = stand::Log::default();
    run(&log, &[Act::Twice], 3, 0);
    assert_eq!(*log.got.borrow(), [(0, 2)]);
}

#[test]
fn sizes() {
    use dope_fiber::mutex::Lock;
    assert_eq!(size_of::<mutex::Handle<Box<u8>>>(), 8);
    assert_eq!(size_of::<mutex::Guard<Box<u8>>>(), 16);
    assert_eq!(size_of::<Lock<Box<u8>>>(), 24);
    assert_eq!(size_of::<mutex::Place<Box<u8>, ()>>(), 0);
}
