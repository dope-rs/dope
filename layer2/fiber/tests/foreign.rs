use dope::wake;
use dope_fiber::{ask, place, time};
use dope_manifold::worker;
use std::{cell, future, marker, pin, task};

pub mod lane;
pub mod stand;

type Users = ask::Handle<lane::Users>;
type Question = ask::Asked<ask::Ask<lane::Users, lane::Bytes, ask::Any>>;
type Asks<'d> = [lane::Place<'d, lane::Users>; 1];

#[derive(Default)]
struct Read;

struct Yield(bool);

impl Future for Yield {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, _: &mut task::Context<'_>) -> task::Poll<()> {
        if self.0 {
            task::Poll::Ready(())
        } else {
            self.0 = true;
            task::Poll::Pending
        }
    }
}

fn pend(fiber: &mut dope_fiber::Frame) {
    use dope_fiber::Await;
    let mut cx = task::Context::from_waker(task::Waker::noop());
    let look = pin::pin!(stand::Count(1).wait(fiber));
    assert!(look.poll(&mut cx).is_pending());
}

struct Blank;

impl<'d> dope_fiber::Gated<'d> for Blank {
    fn gate(&mut self) -> &mut dope_fiber::Gate<'d> {
        panic!("never asked")
    }
}

impl worker::Host for Blank {
    type Log = ();
}

struct Nothing;

impl worker::Wide for Nothing {
    type Own = Self;
    const WIDTH: u8 = 0;
    const BELLS: wake::Size = wake::Size::NONE;
    const NEED: u32 = 0;
    const MORE: u32 = 0;
}

impl<N: worker::Nat> worker::Kinds<'_, N> for Nothing {
    type Host = Blank;
}

struct Late<'l>(&'l mut dope_fiber::Frame);

impl Future for Late<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, _: &mut task::Context<'_>) -> task::Poll<()> {
        task::Poll::Ready(())
    }
}

impl Drop for Late<'_> {
    fn drop(&mut self) {
        pend(self.0);
    }
}

struct Serves<const LATE: bool>;

impl<const LATE: bool> dope_fiber::Service for Serves<LATE> {
    type Input = ();
    type Output = ();

    fn serve(&mut self, (): (), fiber: &mut dope_fiber::Frame) -> impl Future<Output = ()> {
        if !LATE {
            pend(fiber);
        }
        let last = LATE.then_some(Late(fiber));
        async move { drop(last) }
    }
}

fn program<const LATE: bool>() {
    use crate::stand::open;
    open((), |site, net| {
        use dope_fiber::resource::chore::Program;
        use dope_manifold::worker::{Stopped, Worker};
        use dope_test::{Clock, play::What};
        use std::{fs::File, os::fd::AsFd};
        let mut work = Worker {
            ring: site.ring,
            bell: site.bell,
            kinds: Nothing,
            host: Blank,
        };
        let file = File::open("/dev/null").expect("file");
        work.watch(file.as_fd()).expect("watch");
        use dope::timer::Due;
        work.ring.enter(Clock::at(0), Due::PAST);
        net.at(1).done(What::Poll);
        work.ring.enter(Clock::at(1), Due::PAST);
        let end = Program::<()>::run(&mut Serves::<LATE>, (), &mut work);
        assert_eq!(end, Err(Stopped));
    });
}

struct Keep<'d>(marker::PhantomData<&'d ()>);

impl<'d> place::Make for Keep<'d> {
    type Input = (bool, Users);
    type Output<'l>
        = [Vec<u8>; 2]
    where
        Self: 'l;

    async fn make<'l>((late, users): Self::Input, fiber: &'l mut dope_fiber::Frame) -> [Vec<u8>; 2]
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let answer = users.ask(1, lane::Bytes).wait(fiber).await;
        let bytes: &[u8] = answer.expect("answer");
        let first = bytes.to_vec();
        if late {
            program::<true>();
        } else {
            program::<false>();
        }
        Yield(false).await;
        [first, bytes.to_vec()]
    }
}

impl<'d> place::Show<Keep<'d>> for Read {
    type Out = [Vec<u8>; 2];

    fn show<'l>(self, reply: [Vec<u8>; 2], _: &mut dope_fiber::Turn<'_>) -> [Vec<u8>; 2]
    where
        Keep<'d>: 'l,
    {
        reply
    }
}

type Talk<'d, M, const N: usize> = lane::Talk<'d, Asks<'d>, M, Read, N, 64>;

struct Keeps;

impl lane::Game for Keeps {
    type Input<'d> = <Keep<'d> as place::Make>::Input;
    type Out = [Vec<u8>; 2];
    type Held<'d> = ();
    type Talk<'d> = Talk<'d, Keep<'d>, { <Keep as place::Make>::SIZE }>;
}

fn turns<'d, G: lane::Game<Out = [Vec<u8>; 2]>>(
    mut world: lane::World<'_, 'd, G>,
    input: G::Input<'d>,
) {
    let who = world.start(input);
    assert_eq!(world.take::<lane::Users>().len(), 1);
    world.land::<lane::Users>(b"ada", &[(3, Some(0))]);
    assert!(world.one(who).poll.is_pending());
    world.home::<lane::Users>();
    world.lab.net.at(who).bytes(b"x");
    let task::Poll::Ready([first, then]) = world.one(who).poll else {
        panic!("pending")
    };
    assert_eq!(then, first, "one slice in two turns");
}

fn keep(late: bool) {
    lane::play::<Keeps>(1, |world| {
        let input = (late, world.lab.work.host.users.handle(0));
        turns(world, input);
    });
}

#[test]
#[ignore = "child"]
fn serves() {
    keep(false);
}

#[test]
#[ignore = "child"]
fn stops() {
    keep(true);
}

struct Step<'a>(pin::Pin<&'a mut Question>, bool);

impl dope_fiber::Op for Step<'_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        use dope_fiber::ask::part::Try;
        if self.1 {
            return task::Poll::Ready(());
        }
        self.1 = true;
        assert!(self.0.as_mut().step(turn).is_pending());
        task::Poll::Pending
    }
}

struct Again<'a>(pin::Pin<&'a mut Question>);

impl dope_fiber::Await for Again<'_> {
    type Output<'l> = Result<&'l [u8], lane::Bad>;

    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        self.0.as_mut().look(turn, loan)
    }
}

struct Relay<'o, 'd>(marker::PhantomData<(&'o (), &'d ())>);

impl<'o, 'd> place::Make for Relay<'o, 'd> {
    type Input = (Users, &'o mut dope_fiber::Frame);
    type Output<'l>
        = Option<&'o [u8]>
    where
        Self: 'l;

    async fn make<'l>(
        (users, other): Self::Input,
        fiber: &'l mut dope_fiber::Frame,
    ) -> Option<&'o [u8]>
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let mut asked = pin::pin!(users.ask(1, lane::Bytes));
        Step(asked.as_mut(), false).wait(fiber).await;
        Again(asked).wait(other).await.ok()
    }
}

impl<'o, 'd> place::Show<Relay<'o, 'd>> for Read {
    type Out = Option<&'o [u8]>;

    fn show<'l>(self, reply: Self::Out, _: &mut dope_fiber::Turn<'_>) -> Self::Out
    where
        Relay<'o, 'd>: 'l,
    {
        reply
    }
}

struct Relays<'o>(marker::PhantomData<&'o ()>);

impl<'o> lane::Game for Relays<'o> {
    type Input<'d>
        = (Users, &'o mut dope_fiber::Frame)
    where
        Self: 'd;
    type Out = Option<&'o [u8]>;
    type Held<'d>
        = ()
    where
        Self: 'd;
    type Talk<'d>
        = Talk<'d, Relay<'o, 'd>, { <Relay as place::Make>::SIZE }>
    where
        Self: 'd;
}

fn relay(other: &mut dope_fiber::Frame) -> &[u8] {
    let mut out = None;
    lane::play::<Relays>(1, |mut world| {
        let who = world.start((world.lab.work.host.users.handle(0), other));
        assert_eq!(world.take::<lane::Users>().len(), 1);
        world.land::<lane::Users>(b"ada", &[(3, Some(0))]);
        let task::Poll::Ready(answer) = world.one(who).poll else {
            panic!("pending")
        };
        world.home::<lane::Users>();
        out = answer;
    });
    out.expect("answer")
}

struct Ends<'l>(&'l mut dope_fiber::Frame, bool);

impl Future for Ends<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, _: &mut task::Context<'_>) -> task::Poll<()> {
        task::Poll::Ready(())
    }
}

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        if self.1 {
            assert_eq!(relay(self.0), b"ada", "bytes of a turn that is over");
        }
    }
}

struct Before;

impl place::Make for Before {
    type Input = bool;
    type Output<'l>
        = ()
    where
        Self: 'l;

    fn make<'l>(last: bool, fiber: &'l mut dope_fiber::Frame) -> impl Future<Output = ()>
    where
        Self: 'l,
    {
        if !last {
            drop(Ends(fiber, true));
        }
        Ends(fiber, last)
    }
}

fn before(last: bool) {
    pin::pin!(place::Cell::<Before, { <Before as place::Make>::SIZE }>::default()).begin(last);
}

#[test]
#[ignore = "child"]
fn made() {
    before(false);
}

#[test]
#[ignore = "child"]
fn dropped() {
    before(true);
}

type Held<'x> = cell::RefCell<pin::Pin<Box<dope_fiber::Look<'x, time::Sleep>>>>;

struct Glance<'a, 'x>(&'a Held<'x>, bool);

impl Future for Glance<'_, '_> {
    type Output = ();

    fn poll(mut self: pin::Pin<&mut Self>, cx: &mut task::Context<'_>) -> task::Poll<()> {
        if self.1 {
            return task::Poll::Ready(());
        }
        self.1 = true;
        assert!(self.0.borrow_mut().as_mut().poll(cx).is_pending());
        task::Poll::Pending
    }
}

struct Guest<'a, 'x, 'd>(marker::PhantomData<(&'a &'x (), &'d ())>);

impl<'a, 'x, 'd> place::Make for Guest<'a, 'x, 'd> {
    type Input = (Users, &'a Held<'x>);
    type Output<'l>
        = [Vec<u8>; 2]
    where
        Self: 'l;

    async fn make<'l>((users, held): Self::Input, fiber: &'l mut dope_fiber::Frame) -> [Vec<u8>; 2]
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let answer = users.ask(1, lane::Bytes).wait(fiber).await;
        let bytes: &[u8] = answer.expect("answer");
        let first = bytes.to_vec();
        Glance(held, false).await;
        [first, bytes.to_vec()]
    }
}

impl<'a, 'x, 'd> place::Show<Guest<'a, 'x, 'd>> for Read {
    type Out = [Vec<u8>; 2];

    fn show<'l>(self, reply: [Vec<u8>; 2], _: &mut dope_fiber::Turn<'_>) -> [Vec<u8>; 2]
    where
        Guest<'a, 'x, 'd>: 'l,
    {
        reply
    }
}

struct Guests<'a, 'x>(marker::PhantomData<&'a &'x ()>);

impl<'a, 'x> lane::Game for Guests<'a, 'x> {
    type Input<'d>
        = (Users, &'a Held<'x>)
    where
        Self: 'd;
    type Out = [Vec<u8>; 2];
    type Held<'d>
        = ()
    where
        Self: 'd;
    type Talk<'d>
        = Talk<'d, Guest<'a, 'x, 'd>, { <Guest as place::Make>::SIZE }>
    where
        Self: 'd;
}

struct House;

impl place::Make for House {
    type Input = ();
    type Output<'l> = ();

    fn make<'l>((): (), fiber: &'l mut dope_fiber::Frame) -> impl Future<Output = ()>
    where
        Self: 'l,
    {
        use dope::timer::Span;
        use dope_fiber::{Await, time::sleep};
        let never = sleep(Span::NEVER);
        let held = cell::RefCell::new(Box::pin(never.wait(fiber)));
        lane::play::<Guests>(1, |world| {
            let input = (world.lab.work.host.users.handle(0), &held);
            turns(world, input);
        });
        async {}
    }
}

#[test]
#[ignore = "child"]
fn shares() {
    pin::pin!(place::Cell::<House, { <House as place::Make>::SIZE }>::default()).begin(());
}

struct Other<'l> {
    look: pin::Pin<Box<dope_fiber::Look<'l, stand::Count>>>,
    late: bool,
}

impl Other<'_> {
    fn touch(&mut self, late: bool) {
        if self.late == late {
            let mut cx = task::Context::from_waker(task::Waker::noop());
            assert!(self.look.as_mut().poll(&mut cx).is_pending());
        }
    }
}

impl Future for Other<'_> {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, _: &mut task::Context<'_>) -> task::Poll<()> {
        task::Poll::Ready(())
    }
}

impl Drop for Other<'_> {
    fn drop(&mut self) {
        self.touch(true);
    }
}

struct Beside;

impl place::Make for Beside {
    type Input = bool;
    type Output<'l> = ();

    fn make<'l>(late: bool, fiber: &'l mut dope_fiber::Frame) -> impl Future<Output = ()>
    where
        Self: 'l,
    {
        use dope_fiber::Await;
        let look = Box::pin(stand::Count(1).wait(fiber));
        let mut other = Other { look, late };
        other.touch(false);
        other
    }
}

struct Within;

impl place::Make for Within {
    type Input = bool;
    type Output<'l> = ();

    async fn make<'l>(late: bool, _: &'l mut dope_fiber::Frame)
    where
        Self: 'l,
    {
        pin::pin!(place::Cell::<Beside, { <Beside as place::Make>::SIZE }>::default()).begin(late);
        future::pending().await
    }
}

impl place::Show<Within> for Read {
    type Out = ();

    fn show<'l>(self, (): (), _: &mut dope_fiber::Turn<'_>)
    where
        Within: 'l,
    {
    }
}

fn beside(late: bool) {
    let mut cell = pin::pin!(place::Cell::<Within, { <Within as place::Make>::SIZE }>::default());
    cell.as_mut().begin(late);
    let _ = stand::turn(stand::ZERO, |turn| cell.as_mut().poll(turn, Read));
}

#[test]
#[ignore = "child"]
fn begun() {
    beside(false);
}

#[test]
#[ignore = "child"]
fn gone() {
    beside(true);
}

struct Gives;

impl place::Make for Gives {
    type Input = ();
    type Output<'l> = &'l mut dope_fiber::Frame;

    async fn make<'l>((): (), fiber: &'l mut dope_fiber::Frame) -> &'l mut dope_fiber::Frame
    where
        Self: 'l,
    {
        fiber
    }
}

impl place::Show<Gives> for Read {
    type Out = task::Poll<u64>;

    fn show<'l>(
        self,
        frame: &'l mut dope_fiber::Frame,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<u64>
    where
        Gives: 'l,
    {
        use dope_fiber::{Await, Op};
        let thief = dope_fiber::Fiber::new(async move |_own| stand::Count(1).wait(frame).await);
        pin::pin!(thief).poll(turn)
    }
}

#[test]
#[ignore = "child"]
fn theft() {
    let mut cell = pin::pin!(place::Cell::<Gives, { <Gives as place::Make>::SIZE }>::default());
    cell.as_mut().begin(());
    let _ = stand::turn(stand::ZERO, |turn| cell.as_mut().poll(turn, Read));
}

#[test]
#[ignore = "child"]
fn astray() {
    use dope_fiber::Op;
    let body = pin::pin!(dope_fiber::Fiber::new(async |_fiber| {
        future::pending::<()>().await
    }));
    let _ = stand::turn(stand::ZERO, |turn| body.poll(turn));
}

#[test]
fn foreign() {
    for name in [
        "serves", "stops", "made", "dropped", "shares", "begun", "gone", "theft", "astray",
    ] {
        use dope_test::Child;
        Child::new(name).dies("a fiber awaits something that is no operation of its own");
    }
}
