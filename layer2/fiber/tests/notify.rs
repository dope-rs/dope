use dope::timer;
use dope_fiber::{notify, place};
use std::{cell, pin, task};

pub mod stand;

const REST: timer::Span = timer::Span::NEVER;
const NOW: timer::Span = timer::Span::ZERO;

#[derive(Default)]
struct Mail {
    count: cell::Cell<u32>,
    looks: cell::Cell<u32>,
    waker: notify::Waker,
}

struct Hear<'a>(&'a Mail);

impl dope_fiber::Op for Hear<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        let mail = self.0;
        mail.looks.set(mail.looks.get() + 1);
        if let Some(left) = mail.count.get().checked_sub(1) {
            mail.count.set(left);
            return task::Poll::Ready(());
        }
        mail.waker.register(turn.wake());
        task::Poll::Pending
    }
}

struct Say<'a>(&'a Mail);

impl Drop for Say<'_> {
    fn drop(&mut self) {
        self.0.count.set(self.0.count.get() + 1);
        self.0.waker.wake();
    }
}

#[derive(Default)]
struct State {
    mail: Mail,
    other: Mail,
    line: notify::Notify,
}

#[derive(Clone, Copy)]
enum Act {
    Wait,
    Calls(u32),
    Late(u32),
    All,
    Early,
    Limit,
    Lose,
    Keep,
    Hear(u32),
    Say(u32),
    Soon(u32),
    Moved,
}

#[derive(Clone, Copy)]
struct Job<'d>(Act, u8, &'d State);

impl place::Make for Job<'_> {
    type Input = Self;
    type Output<'l>
        = u8
    where
        Self: 'l;

    async fn make<'l>(Job(act, id, log): Self, fiber: &'l mut dope_fiber::Frame) -> u8
    where
        Self: 'l,
    {
        use dope_fiber::{Await, Op, several::Either, time::sleep};
        let line = &log.line;
        let span = timer::Span::ms(1);
        match act {
            Act::Wait => line.notified().wait(fiber).await,
            Act::Calls(count) => (0..count).for_each(|_| line.notify_one()),
            Act::Late(count) => {
                for _ in 0..count {
                    sleep(span).wait(fiber).await;
                    line.notify_one();
                }
            }
            Act::All => {
                sleep(span).wait(fiber).await;
                line.notify_waiters();
            }
            Act::Early => {
                let early = line.notified();
                sleep(timer::Span::ms(3)).wait(fiber).await;
                early.wait(fiber).await;
            }
            Act::Limit => {
                let race = line.notified().select(sleep(span));
                assert_eq!(race.wait(fiber).await, Either::Right(()));
            }
            Act::Lose | Act::Keep => {
                let race = sleep(span).select(line.notified());
                assert_eq!(race.wait(fiber).await, Either::Left(()));
                if matches!(act, Act::Keep) {
                    line.notified().wait(fiber).await;
                }
            }
            Act::Hear(count) => {
                for _ in 0..count {
                    Hear(&log.mail).wait(fiber).await;
                }
            }
            Act::Say(count) => {
                sleep(span).wait(fiber).await;
                (0..count).for_each(|_| drop(Say(&log.mail)));
            }
            Act::Soon(count) => (0..count).for_each(|_| drop(Say(&log.mail))),
            Act::Moved => {
                let race = Hear(&log.mail).select(sleep(span));
                assert_eq!(race.wait(fiber).await, Either::Right(()));
                Hear(&log.other).wait(fiber).await;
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
        = ()
    where
        Self: 'd;
}

fn play(acts: &[Act], passes: usize, outside: usize) -> stand::Log<State> {
    use crate::stand::open;
    let log = stand::Log::default();
    let stock = Stock(dope_fiber::Lease::take().expect("lease"), &log);
    open(stock, |site, net| {
        use crate::stand::{Host, ZERO};
        use dope_fiber::{Gate, notify::Keeper};
        use dope_manifold::{chore::Team, worker::Worker};
        use dope_test::play::Lab;
        let Stock(lease, log) = site.store;
        let log = *log;
        let mut host = Host(Gate::open(lease), ());
        let keeper = Keeper::new(&host.0);
        let rows = acts.iter().enumerate().map(|(id, &act)| {
            use dope_fiber::resource::chore::Every;
            let job = Job(act, id as u8, &log.state);
            Every::<_, Job, _, (), { <Job as place::Make>::SIZE }>::new(REST, job, log)
        });
        let team = Team::<_, 4>::new(rows, &mut host);
        let work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: (keeper, team),
            host,
        };
        let mut lab = Lab {
            work,
            net,
            now: ZERO,
        };
        for pass in 1..=passes {
            log.pass(pass, &mut lab);
            if pass == outside {
                log.state.line.notify_one();
            }
        }
    });
    log
}

fn check(log: &stand::Log<State>, got: &[(u8, usize)], rest: &[timer::Span]) {
    assert_eq!(*log.got.borrow(), got);
    assert_eq!(*log.rest.borrow(), rest);
}

#[test]
fn line() {
    let log = play(&[Act::Wait, Act::Wait, Act::Wait, Act::Late(2)], 5, 0);
    assert_eq!(*log.got.borrow(), [(0, 3), (3, 3), (1, 4)]);
    assert_eq!(log.rest.borrow()[1..], [NOW, NOW, REST, REST]);
}

#[test]
fn permit() {
    let log = play(&[Act::Calls(2), Act::Wait, Act::Wait], 2, 0);
    check(&log, &[(0, 1), (1, 1)], &[REST, REST]);
}

#[test]
fn outside() {
    let log = play(&[Act::Wait, Act::Wait], 3, 1);
    check(&log, &[(0, 2)], &[REST, REST, REST]);
}

#[test]
fn all() {
    let log = play(&[Act::Early, Act::Wait, Act::All, Act::Wait], 4, 0);
    assert_eq!(*log.got.borrow(), [(2, 2), (1, 3), (3, 3), (0, 3)]);
    assert_eq!(log.rest.borrow()[1..], [NOW, REST, REST]);
}

#[test]
fn none() {
    let log = play(&[Act::All, Act::Keep], 4, 0);
    assert_eq!(*log.got.borrow(), [(0, 2)]);
    assert_eq!(log.rest.borrow()[2..], [REST, REST]);
}

#[test]
fn gone() {
    let log = play(&[Act::Wait, Act::Limit, Act::Wait], 5, 2);
    assert_eq!(*log.got.borrow(), [(1, 2), (0, 3)]);
    log.state.line.notify_one();
    let log = play(&[Act::Limit, Act::Wait, Act::Limit, Act::Wait], 4, 2);
    assert_eq!(*log.got.borrow(), [(0, 2), (2, 2), (1, 3)]);
}

#[test]
fn passed() {
    let log = play(&[Act::Late(1), Act::Lose, Act::Wait], 4, 0);
    assert_eq!(*log.got.borrow(), [(0, 2), (1, 2), (2, 3)]);
    assert_eq!(log.rest.borrow()[1..], [NOW, REST, REST]);
}

#[test]
fn kept() {
    let log = play(&[Act::Late(1), Act::Keep], 3, 0);
    assert_eq!(*log.got.borrow(), [(0, 2), (1, 2)]);
}

#[test]
fn over() {
    let log = play(&[Act::Wait], 1, 1);
    assert!(log.got.borrow().is_empty());
    check(&play(&[], 2, 0), &[], &[REST, REST]);
}

#[test]
fn mail() {
    let log = play(&[Act::Hear(2), Act::Say(2)], 4, 0);
    assert_eq!(*log.got.borrow(), [(1, 2), (0, 3)]);
    assert_eq!(log.rest.borrow()[1..], [NOW, REST, REST]);
    assert_eq!(log.state.mail.looks.get(), 3, "one call for both");
}

#[test]
fn before() {
    let log = play(&[Act::Soon(1), Act::Hear(1)], 2, 0);
    check(&log, &[(0, 1), (1, 1)], &[REST, REST]);
    assert_eq!(
        log.state.mail.looks.get(),
        1,
        "a waiter looks before it registers"
    );
}

#[test]
fn last() {
    let log = play(&[Act::Hear(1), Act::Hear(1), Act::Say(1)], 5, 0);
    assert_eq!(*log.got.borrow(), [(2, 2), (1, 3)]);
    assert_eq!(log.rest.borrow()[1..], [NOW, REST, REST, REST]);
}

#[test]
fn moved() {
    let log = play(&[Act::Moved, Act::Say(1)], 6, 0);
    assert_eq!(*log.got.borrow(), [(1, 2)], "the place waits for another");
    assert_eq!(log.rest.borrow()[1..], [NOW, REST, REST, REST, REST]);
    let state = &log.state;
    let looks = (state.mail.looks.get(), state.other.looks.get());
    assert_eq!(looks, (2, 2), "one turn in vain and no more");
    assert_eq!((state.mail.count.get(), state.other.count.get()), (1, 0));
}

#[test]
fn sizes() {
    use dope_fiber::notify::Notified;
    assert_eq!(size_of::<notify::Waker>(), 4);
    assert_eq!(size_of::<Notified>(), 16);
    assert!(size_of::<notify::Notify>() <= 56);
}
