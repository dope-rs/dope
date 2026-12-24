use dope::timer;
use dope_fiber::{
    ask::{self, part},
    place, time,
};
use dope_manifold::{desk, io, keep};
use std::{cell, marker, pin, task};

pub mod lane;
pub mod stand;

type Question =
    pin::Pin<Box<part::Values<ask::Asked<ask::Ask<lane::Users, lane::Text, ask::Any>>>>>;
type Held = cell::RefCell<Option<Question>>;

struct Input<'d> {
    case: Case<'d>,
    users: ask::Handle<lane::Users>,
    posts: ask::Handle<lane::Posts>,
}

impl<'d> Input<'d> {
    fn new(case: Case<'d>, host: &lane::Host<'d, impl Sized>) -> Self {
        Self {
            case,
            users: host.users.handle(0),
            posts: host.posts.handle(1),
        }
    }
}

#[derive(Clone, Copy)]
enum Case<'d> {
    One,
    /// to the connections of this group
    At(usize),
    Two,
    Lines,
    Fields,
    Pairs,
    Three,
    Own,
    Side,
    Both,
    Mixed,
    Late,
    Change(bool),
    Again,
    Noted,
    Long,
    Lose,
    Greedy,
    First,
    Tick,
    Leave(&'d Held),
    Start(&'d Held),
    Steal(&'d Held),
}

enum Out<'l> {
    Text(&'l str),
    Two(&'l str, &'l str),
    Lines(lane::View<'l>),
    Own(String),
}

struct Poll<'d>(&'d Held);

impl dope_fiber::Op for Poll<'_> {
    type Output = Result<String, lane::Bad>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        let mut held = self.0.borrow_mut();
        held.as_mut().expect("a question").as_mut().poll(turn)
    }
}

struct Greedy(
    ask::Handle<lane::Users>,
    ask::Asked<ask::Ask<lane::Users, lane::Text, ask::Any>>,
);

impl dope_fiber::Await for Greedy {
    type Output<'l> = Result<&'l str, lane::Bad>;

    fn look<'l>(
        mut self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
        loan: dope_fiber::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        use dope_fiber::Op as _;
        use std::task::ready;
        let first = pin::Pin::new(&mut self.1);
        let text = ready!(part::Try::look(first, turn, loan))?;
        let copy = text.to_owned();
        let next = pin::pin!(self.0.ask(2, lane::Text).into_owned());
        assert!(next.poll(turn).is_pending());
        assert_eq!(text, copy, "what is lent lies still");
        task::Poll::Ready(Ok(text))
    }
}

fn sleep(ms: u64) -> time::Sleep {
    time::sleep(timer::Span::ms(ms))
}

struct Body<'d>(marker::PhantomData<&'d ()>);

impl<'d> place::Make for Body<'d> {
    type Input = Input<'d>;
    type Output<'l>
        = Result<Out<'l>, lane::Bad>
    where
        Self: 'l;

    async fn make<'l>(
        input: Input<'d>,
        fiber: &'l mut dope_fiber::Frame,
    ) -> Result<Out<'l>, lane::Bad>
    where
        Self: 'l,
    {
        use crate::lane::{Change, Lines, Noted};
        use dope_fiber::{
            Await, Fiber, Op,
            several::{Either, Join, TryJoin},
        };
        let Input { case, users, posts } = input;
        let limit = timer::Span::ms(10);
        Ok(match case {
            Case::One => Out::Text(users.ask(1, lane::Text).wait(fiber).await?),
            Case::At(group) => Out::Own(users.at(group, 1, lane::Text).wait(fiber).await?),
            Case::Two => {
                let pair = (users.ask(1, lane::Text), posts.ask(2, lane::Text));
                let (user, post) = pair.try_join().wait(fiber).await?;
                Out::Two(user, post)
            }
            Case::Lines => Out::Lines(users.ask(1, Lines).wait(fiber).await?),
            Case::Fields => {
                let id = users.ask(1, lane::Text).wait(fiber).await?;
                let post = posts.ask(id.parse().expect("number"), lane::Text);
                Out::Text(post.wait(fiber).await?)
            }
            Case::Pairs => {
                let first = (users.ask(1, lane::Text), users.ask(2, lane::Text));
                let (a, b) = first.try_join().wait(fiber).await?;
                let sum = a.len() + b.len();
                let next = (users.ask(3, lane::Text), users.ask(4, lane::Text));
                let (c, d) = next.try_join().wait(fiber).await?;
                Out::Own(format!("{sum}{c}{d}"))
            }
            Case::Three => {
                let all = [1, 2, 3].map(|id| users.ask(id, lane::Text));
                Out::Own(all.try_join().wait(fiber).await?.collect())
            }
            Case::Own => {
                let both = Fiber::new(async move |fiber| {
                    let both = (users.ask(1, lane::Text), posts.ask(2, lane::Text));
                    let (user, post) = both.try_join().wait(fiber).await?;
                    let both = user.to_owned() + post;
                    sleep(5).wait(fiber).await;
                    Ok::<_, lane::Bad>(both)
                });
                Out::Own(both.wait(fiber).await?)
            }
            Case::Side => {
                use dope_fiber::several::Group;
                let mut group = pin::pin!(Group::<_, 3>::default());
                for id in 1..=3 {
                    let place = group.as_mut().vacant().expect("place");
                    place.insert(Fiber::new(async move |fiber| {
                        let text = users.ask(id, lane::Text).wait(fiber).await?;
                        let next = id + text.len() as u8;
                        let more = users.ask(next, lane::Text).wait(fiber).await?;
                        Ok::<_, lane::Bad>(format!("{next}{more}"))
                    }));
                }
                let mut all = String::new();
                while let Some(one) = group.as_mut().next().wait(fiber).await {
                    all += &one?;
                }
                Out::Own(all)
            }
            Case::Both => {
                let both = (
                    users.ask(1, Lines).into_owned(),
                    posts.ask(2, lane::Text).into_owned(),
                );
                let (lines, post) = both.join().wait(fiber).await;
                Out::Own(format!("{:?}{:?}", lines?, post?))
            }
            Case::Mixed => {
                let ready = Fiber::new(async |_fiber| Ok::<_, lane::Bad>(7));
                let (user, n) = (users.ask(1, lane::Text), ready)
                    .try_join()
                    .wait(fiber)
                    .await?;
                assert_eq!(n, 7);
                Out::Text(user)
            }
            Case::Late => Out::Text(users.ask(1, lane::Text).timeout(limit).wait(fiber).await?),
            Case::Change(keeps) => Out::Own(
                users
                    .ask(1, Change(keeps))
                    .timeout(limit)
                    .wait(fiber)
                    .await?,
            ),
            Case::Again => {
                let late = users.ask(1, lane::Text).timeout(limit).wait(fiber).await;
                assert_eq!(late, Err(lane::Bad::Late));
                Out::Text(users.ask(2, lane::Text).wait(fiber).await?)
            }
            Case::Noted => Out::Text(users.ask(1, Noted("key=val;")).wait(fiber).await?),
            Case::Long => {
                let long = users.ask(1, Noted(LONG)).into_owned();
                let (long, short) = (long, users.ask(2, lane::Text).into_owned())
                    .try_join()
                    .wait(fiber)
                    .await?;
                Out::Own(long + &short)
            }
            Case::Lose => {
                let pair = (
                    users.ask(1, lane::Text).into_owned(),
                    posts.ask(2, lane::Text).into_owned(),
                );
                let end = Fiber::new(async |fiber| {
                    sleep(3).wait(fiber).await;
                    Err::<(String, String), _>(lane::Bad::Late)
                });
                let lost = pair.try_join().race(end).wait(fiber).await;
                assert_eq!(lost, Err(lane::Bad::Late));
                sleep(3).wait(fiber).await;
                Out::Own(String::from("lost"))
            }
            Case::Greedy => Out::Text(Greedy(users, users.ask(1, lane::Text)).wait(fiber).await?),
            Case::First => {
                let first = users.ask(1, lane::Text).select(posts.ask(2, lane::Text));
                let (Either::Left(text) | Either::Right(text)) = first.wait(fiber).await;
                Out::Text(text?)
            }
            Case::Tick => match sleep(5).select(users.ask(1, lane::Text)).wait(fiber).await {
                Either::Left(()) => {
                    Out::Own(users.ask(3, lane::Text).wait(fiber).await?.to_owned())
                }
                Either::Right(user) => Out::Own(user?.to_owned()),
            },
            Case::Leave(held) => {
                *held.borrow_mut() = Some(Box::pin(users.ask(1, lane::Text).into_owned()));
                assert!(Poll(held).now_or_never().wait(fiber).await.is_none());
                Out::Own(String::new())
            }
            Case::Start(held) => {
                *held.borrow_mut() = Some(Box::pin(users.ask(1, lane::Text).into_owned()));
                assert!(Poll(held).now_or_never().wait(fiber).await.is_none());
                sleep(1).wait(fiber).await;
                Out::Own(users.ask(9, lane::Text).into_owned().wait(fiber).await?)
            }
            Case::Steal(held) => {
                let late = Fiber::new(async |fiber| {
                    use crate::stand::Count;
                    Count(1).wait(fiber).await;
                    Poll(held).wait(fiber).await
                });
                let both = (late, users.ask(5, lane::Text).into_owned()).join();
                let (stolen, mine) = both.wait(fiber).await;
                assert_eq!(stolen, Err(lane::Bad::Full(0)));
                Out::Own(mine?)
            }
        })
    }
}

#[derive(Default)]
struct Write;

impl<'d> place::Show<Body<'d>> for Write {
    type Out = Result<String, lane::Bad>;

    fn show<'l>(
        self,
        reply: Result<Out<'l>, lane::Bad>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> Result<String, lane::Bad>
    where
        Body<'d>: 'l,
    {
        let text = match reply? {
            Out::Text(text) => text.to_owned(),
            Out::Two(a, b) => format!("{a}+{b}"),
            Out::Lines(view) => view.0.lines().collect(),
            Out::Own(text) => text,
        };
        assert!(turn.io.space.put(text.as_bytes()).is_ok());
        Ok(text)
    }
}

struct Test<const J: usize, const POSTS: usize = 1, const TX: usize = 100>;

impl<const J: usize, const POSTS: usize, const TX: usize> lane::Game for Test<J, POSTS, TX> {
    type Input<'d> = Input<'d>;
    type Out = Result<String, lane::Bad>;
    type Held<'d> = Held;
    type Talk<'d> = lane::Talk<
        'd,
        (
            [lane::Place<'d, lane::Users>; J],
            [lane::Place<'d, lane::Posts>; POSTS],
        ),
        Body<'d>,
        Write,
        { <Body as place::Make>::SIZE },
        TX,
    >;
}

const DONE: Option<u8> = Some(0);

#[test]
fn one() {
    lane::play::<Test<1>>(1, |mut world| {
        let text = "the row as it came";
        for cut in [0, 4] {
            let who = world.come(Input::new(Case::One, &world.lab.work.host));
            let turn = world.one(who);
            assert_eq!(
                (turn.poll, turn.step),
                (task::Poll::Pending, io::Step::Wait)
            );
            assert!(turn.due.is_none());
            assert_eq!(turn.left, 100);
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            if cut > 0 {
                world.land::<lane::Users>(&text.as_bytes()[..cut], &[(cut, None)]);
                let turn = world.one(who);
                assert!(turn.poll.is_pending());
                assert_eq!(turn.left, 100);
                world.home::<lane::Users>();
            }
            let rest = &text.as_bytes()[cut..];
            world.land::<lane::Users>(rest, &[(rest.len(), DONE)]);
            let turn = world.one(who);
            assert_eq!(turn.poll, task::Poll::Ready(Ok(text.to_owned())));
            assert_eq!(turn.left, 100 - text.len());
            world.home::<lane::Users>();
            assert_eq!(world.lab.net.at(who).sent(usize::MAX), text.as_bytes());
            world.leave(who);
        }
    });
}

/// a pool of one group: a question to another fails at once
#[test]
fn group() {
    lane::play::<Test<1>>(1, |mut world| {
        let who = world.start(Input::new(Case::At(0), &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(b"ada", &[(3, DONE)]);
        assert_eq!(world.one(who).poll, task::Poll::Ready(Ok("ada".to_owned())));
        assert_eq!(world.lab.net.at(who).sent(usize::MAX), b"ada");
        world.leave(who);
        let who = world.come(Input::new(Case::At(1), &world.lab.work.host));
        let none = Err(lane::Bad::Full(0));
        assert_eq!(world.one(who).poll, task::Poll::Ready(none));
        assert_eq!(world.take::<lane::Users>(), []);
    });
}

#[test]
fn lines() {
    lane::play::<Test<1>>(1, |mut world| {
        let who = world.start(Input::new(Case::Lines, &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>().len(), 1);
        world.land::<lane::Users>(b"a\nbc\nd\n", &[(7, Some(3))]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("abcd")))
        );
    });
}

#[test]
fn two() {
    for (first, together) in [(true, false), (false, false), (true, true)] {
        lane::play::<Test<1>>(1, |mut world| {
            let who = world.start(Input::new(Case::Two, &world.lab.work.host));
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            assert_eq!(world.take::<lane::Posts>(), [(2, vec![])]);
            for user in [first, !first] {
                if user {
                    world.land::<lane::Users>(b"ada", &[(3, DONE)]);
                } else {
                    world.land::<lane::Posts>(b"note", &[(4, DONE)]);
                }
                if !together && user == first {
                    assert!(world.one(who).poll.is_pending());
                    world.home::<lane::Users>();
                    world.home::<lane::Posts>();
                }
            }
            let turn = world.one(who);
            assert_eq!(turn.poll, task::Poll::Ready(Ok(String::from("ada+note"))));
            assert_eq!(turn.left, 92);
            world.home::<lane::Users>();
            world.home::<lane::Posts>();
        });
    }
}

#[test]
fn fields() {
    lane::play::<Test<1>>(1, |mut world| {
        let who = world.start(Input::new(Case::Fields, &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(b"42", &[(2, DONE)]);
        let turn = world.one(who);
        assert!(turn.poll.is_pending());
        assert_eq!(turn.left, 100);
        world.home::<lane::Users>();
        assert_eq!(world.take::<lane::Posts>(), [(42, vec![])]);
        world.land::<lane::Posts>(b"post", &[(4, DONE)]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("post")))
        );
    });
}

#[test]
fn pairs() {
    lane::play::<Test<2>>(2, |mut world| {
        let who = world.start(Input::new(Case::Pairs, &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![]), (2, vec![])]);
        world.land::<lane::Users>(b"aabbb", &[(2, DONE), (3, DONE)]);
        assert!(world.one(who).poll.is_pending());
        world.home::<lane::Users>();
        assert_eq!(world.take::<lane::Users>(), [(3, vec![]), (4, vec![])]);
        world.land::<lane::Users>(b"cd", &[(1, DONE), (1, DONE)]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("5cd")))
        );
        let three = world.come(Input::new(Case::Three, &world.lab.work.host));
        let turn = world.one(three);
        assert_eq!(turn.poll, task::Poll::Ready(Err(lane::Bad::Full(2))));
        assert_eq!(turn.left, 100);
        assert_eq!(world.take::<lane::Users>(), []);
    });
}

#[test]
fn room() {
    for i in 0..3 {
        lane::play::<Test<1>>(1, |mut world| {
            let case = [Case::Two, Case::Own, Case::Both][i];
            let who = world.come(Input::new(case, &world.lab.work.host));
            world.lab.work.host.test.fill = 100;
            let turn = world.one(who);
            assert!(turn.poll.is_pending());
            assert_eq!((turn.step, turn.left), (io::Step::Wait, 0), "a full window");
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            assert_eq!(world.take::<lane::Posts>(), [(2, vec![])]);
            assert_eq!(world.lab.net.at(who).sent(usize::MAX), [b'o'; 100]);
            world.leave(who);
            world.land::<lane::Users>(b"", &[(0, DONE)]);
            world.land::<lane::Posts>(b"", &[(0, DONE)]);
            world.pass();
        });
    }
}

#[test]
fn own() {
    for i in 0..3 {
        lane::play::<Test<1>>(1, |mut world| {
            let case = [Case::Own, Case::Both, Case::Mixed][i];
            let who = world.start(Input::new(case, &world.lab.work.host));
            assert_eq!(world.take::<lane::Users>().len(), 1);
            if !matches!(case, Case::Mixed) {
                assert_eq!(world.take::<lane::Posts>().len(), 1);
                world.land::<lane::Posts>(b"note", &[(4, DONE)]);
            } else {
                assert!(world.take::<lane::Posts>().is_empty());
            }
            world.land::<lane::Users>(b"ada", &[(3, Some(1))]);
            let turn = world.one(who);
            world.home::<lane::Users>();
            world.home::<lane::Posts>();
            let want = match case {
                Case::Own => {
                    assert!(turn.poll.is_pending());
                    assert_eq!(turn.left, 100);
                    let now = dope_test::Clock::tick(6);
                    assert!(turn.due.is_past(now));
                    assert_eq!(
                        world.at(who, now).poll,
                        task::Poll::Ready(Ok(String::from("adanote")))
                    );
                    return;
                }
                Case::Both => "[\"ada\"]\"note\"",
                _ => "ada",
            };
            assert_eq!(turn.poll, task::Poll::Ready(Ok(want.to_owned())));
            assert_eq!(turn.left, 100 - want.len());
        });
    }
}

#[test]
fn late() {
    for (lands, again) in [(true, false), (false, false), (false, true)] {
        lane::play::<Test<1>>(1, |mut world| {
            let case = if again { Case::Again } else { Case::Late };
            let who = world.come(Input::new(case, &world.lab.work.host));
            let turn = world.one(who);
            assert!(turn.poll.is_pending());
            assert_eq!(turn.due, stand::ZERO.after(timer::Span::ms(10)));
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            if lands {
                world.land::<lane::Users>(b"tie", &[(3, DONE)]);
            }
            let turn = world.at(who, dope_test::Clock::tick(11));
            if lands {
                assert_eq!(turn.poll, task::Poll::Ready(Ok(String::from("tie"))));
            } else if let Case::Late = case {
                assert_eq!(turn.poll, task::Poll::Ready(Err(lane::Bad::Late)));
                assert_eq!(turn.left, 100);
                world.land::<lane::Users>(b"late", &[(4, DONE)]);
                world.pass();
            } else {
                assert!(turn.poll.is_pending());
                assert_eq!(world.take::<lane::Users>(), [(2, vec![])]);
                world.land::<lane::Users>(b"late2nd", &[(4, DONE), (3, DONE)]);
                assert_eq!(
                    world.one(who).poll,
                    task::Poll::Ready(Ok(String::from("2nd")))
                );
            }
            world.home::<lane::Users>();
        });
    }
}

#[test]
fn open() {
    for keeps in [false, true] {
        for (is_sent, is_lost) in [(false, false), (true, false), (true, true)] {
            lane::play::<Test<1>>(1, |mut world| {
                let who = world.come(Input::new(Case::Change(keeps), &world.lab.work.host));
                assert!(world.one(who).poll.is_pending());
                if is_sent {
                    assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
                }
                if is_lost {
                    world.lose();
                }
                let why = is_lost.then_some(desk::Miss::Long);
                let want = match why {
                    why if keeps && is_sent => lane::Bad::Open(why),
                    Some(miss) => lane::Bad::Miss(miss),
                    None => lane::Bad::Late,
                };
                let turn = world.at(who, dope_test::Clock::tick(11));
                assert_eq!(turn.poll, task::Poll::Ready(Err(want)));
                if is_sent && !is_lost {
                    world.land::<lane::Users>(b"late", &[(4, DONE)]);
                    world.pass();
                    world.home::<lane::Users>();
                }
            });
        }
    }
}

#[test]
fn gone() {
    for stage in 0..4 {
        for quits in [false, true] {
            lane::play::<Test<1>>(if quits { 1 } else { 2 }, |mut world| {
                let who = world.come(Input::new(Case::Lose, &world.lab.work.host));
                let turn = world.one(who);
                assert!(turn.poll.is_pending());
                assert_eq!(turn.left, 100);
                if stage > 0 {
                    assert_eq!(world.take::<lane::Users>().len(), 1);
                }
                if stage > 1 {
                    assert_eq!(world.take::<lane::Posts>().len(), 1);
                }
                if stage > 2 {
                    world.land::<lane::Users>(b"ada", &[(3, DONE)]);
                    assert!(world.one(who).poll.is_pending());
                    world.home::<lane::Users>();
                }
                if quits {
                    world.leave(who);
                } else {
                    let turn = world.at(who, dope_test::Clock::tick(4));
                    assert!(turn.poll.is_pending());
                    assert_eq!(turn.left, 100);
                }
                assert_eq!(world.take::<lane::Users>(), []);
                assert_eq!(world.take::<lane::Posts>(), []);
                if stage == 1 || stage == 2 {
                    world.land::<lane::Users>(b"ada", &[(3, DONE)]);
                }
                if stage > 1 {
                    world.land::<lane::Posts>(b"note", &[(4, DONE)]);
                }
                world.pass();
                if stage > 0 {
                    world.home::<lane::Users>();
                }
                if stage > 1 {
                    world.home::<lane::Posts>();
                }
                let next = world.start(Input::new(Case::One, &world.lab.work.host));
                assert_eq!(next == who, quits);
                assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
                world.land::<lane::Users>(b"on", &[(2, DONE)]);
                assert_eq!(
                    world.one(next).poll,
                    task::Poll::Ready(Ok(String::from("on")))
                );
                world.home::<lane::Users>();
            });
        }
    }
}

#[test]
fn fault() {
    lane::play::<Test<1>>(1, |mut world| {
        for long in [false, true] {
            let who = world.start(Input::new(Case::One, &world.lab.work.host));
            assert_eq!(world.take::<lane::Users>().len(), 1);
            if long {
                world.land::<lane::Users>(&[b'l'; 41], &[(41, None)]);
            } else {
                world.fail();
            }
            let turn = world.one(who);
            assert_eq!(
                turn.poll,
                task::Poll::Ready(Err(lane::Bad::Miss(desk::Miss::Long)))
            );
            assert_eq!(turn.left, 100);
            world.leave(who);
        }
    });
}

#[test]
fn moved() {
    lane::play::<Test<1>>(2, |mut world| {
        let held = world.held;
        let first = world.start(Input::new(Case::Start(held), &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        let thief = world.start(Input::new(Case::Steal(held), &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(5, vec![])]);
        world.land::<lane::Users>(b"firstmine", &[(5, DONE), (4, DONE)]);
        let [a, b] = world.turn(dope_test::Clock::tick(1)) else {
            panic!("two turns")
        };
        assert_eq!([a.who, b.who], [first, thief]);
        assert!(a.poll.is_pending());
        assert_eq!(b.poll, task::Poll::Ready(Ok(String::from("mine"))));
        assert_eq!(b.left, 96);
        let turn = world.at(first, dope_test::Clock::tick(2));
        assert_eq!(turn.poll, task::Poll::Ready(Err(lane::Bad::Full(1))));
        world.leave(first);
        world.home::<lane::Users>();
        assert_eq!(
            world.start(Input::new(Case::One, &world.lab.work.host)),
            first
        );
    });
}

/// a new question stands in the place of an old one
#[test]
fn stale() {
    lane::play::<Test<1>>(1, |mut world| {
        let held = world.held;
        let who = world.come(Input::new(Case::Leave(held), &world.lab.work.host));
        assert!(world.one(who).poll.is_ready());
        world.leave(who);
        let next = world.start(Input::new(Case::Steal(held), &world.lab.work.host));
        assert_eq!(next, who);
        assert_eq!(world.take::<lane::Users>(), [(5, vec![])]);
        world.land::<lane::Users>(b"mine", &[(4, DONE)]);
        let want = Ok(String::from("mine"));
        assert_eq!(world.one(who).poll, task::Poll::Ready(want));
    });
}

#[test]
fn past() {
    lane::play::<Test<1>>(1, |mut world| {
        let held = world.held;
        let who = world.start(Input::new(Case::Start(held), &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.leave(who);
        world.land::<lane::Users>(b"old", &[(3, DONE)]);
        world.pass();
        world.home::<lane::Users>();
        assert_eq!(world.come(Input::new(Case::One, &world.lab.work.host)), who);
        assert!(world.one(who).poll.is_pending());
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        *held.borrow_mut() = None;
        world.lab.net.at(who).bytes(b"x");
        assert!(world.one(who).poll.is_pending());
        world.land::<lane::Users>(b"new", &[(3, DONE)]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("new")))
        );
    });
}

const LONG: &str = "a question of fifty-one bytes on pages of sixteen..";

#[test]
fn long() {
    use crate::lane::Peer;
    lane::play::<Test<2>>(1, |mut world| {
        use dope_test::play::What;
        let who = world.start(Input::new(Case::Long, &world.lab.work.host));
        world.lab.net.at(lane::Users::SLOT).done(What::Connect);
        let mut sent = Vec::new();
        for _ in 0..20 {
            world.turn(stand::ZERO);
            if world.lab.net.at(lane::Users::SLOT).is_flying(What::Send) {
                sent.extend(world.lab.net.at(lane::Users::SLOT).sent(usize::MAX));
            }
        }
        let (mut said, mut left) = (Vec::<u8>::new(), &sent[..]);
        while let [1, count, rest @ ..] = left {
            let (part, rest) = rest.split_at((*count).into());
            assert!(part.len() <= 16);
            said.extend(part);
            left = rest;
        }
        assert_eq!(said, LONG.as_bytes());
        assert_eq!(left, [2, 0], "the next one behind it");
        world.pass();
        world.land::<lane::Users>(b"oneto", &[(3, DONE), (2, DONE)]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("oneto")))
        );
    });
}

#[test]
fn noted() {
    lane::play::<Test<1>>(3, |mut world| {
        let ids = [(); 3].map(|()| {
            let who = world.come(Input::new(Case::Noted, &world.lab.work.host));
            assert_eq!(world.one(who).step, io::Step::Wait);
            who
        });
        let bytes = b"key=val;".to_vec();
        assert_eq!(
            world.take::<lane::Users>(),
            [(); 3].map(|()| (1, bytes.clone()))
        );
        world.land::<lane::Users>(b"abc", &[(1, DONE), (1, DONE), (1, DONE)]);
        let turns = world.turn(stand::ZERO);
        assert_eq!(turns.len(), 3);
        for ((turn, id), text) in turns.iter().zip(ids).zip(["a", "b", "c"]) {
            assert_eq!(turn.who, id);
            assert_eq!(turn.poll, task::Poll::Ready(Ok(String::from(text))));
        }
        world.home::<lane::Users>();
    });
}

#[test]
fn side() {
    lane::play::<Test<3>>(1, |mut world| {
        let who = world.start(Input::new(Case::Side, &world.lab.work.host));
        for (ids, bytes) in [([1, 2, 3], b"abbccc"), ([2, 4, 6], b"xyyzzz")] {
            let asked = ids.map(|id| (id, vec![]));
            assert_eq!(world.take::<lane::Users>(), asked);
            world.land::<lane::Users>(bytes, &[(1, DONE), (2, DONE), (3, DONE)]);
            assert_eq!(world.one(who).poll.is_ready(), ids[0] == 2);
            world.home::<lane::Users>();
        }
    });
}

#[test]
fn first() {
    for users in [true, false] {
        lane::play::<Test<1>>(1, |mut world| {
            let who = world.start(Input::new(Case::First, &world.lab.work.host));
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            assert_eq!(world.take::<lane::Posts>(), [(2, vec![])]);
            if users {
                world.land::<lane::Users>(b"ada", &[(3, DONE)]);
            } else {
                world.land::<lane::Posts>(b"ada", &[(3, DONE)]);
            }
            let want = Ok(String::from("ada"));
            assert_eq!(world.one(who).poll, task::Poll::Ready(want));
        });
    }
}

#[test]
fn tick() {
    for lands in [true, false] {
        lane::play::<Test<1>>(1, |mut world| {
            let who = world.start(Input::new(Case::Tick, &world.lab.work.host));
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            if !lands {
                let turn = world.at(who, dope_test::Clock::tick(6));
                assert!(turn.poll.is_pending());
                assert_eq!(world.take::<lane::Users>(), [(3, vec![])]);
                world.land::<lane::Users>(b"late", &[(4, DONE), (0, DONE)]);
                let want = Ok(String::new());
                assert_eq!(world.one(who).poll, task::Poll::Ready(want));
                return;
            }
            world.land::<lane::Users>(b"ada", &[(3, DONE)]);
            let want = Ok(String::from("ada"));
            assert_eq!(world.one(who).poll, task::Poll::Ready(want));
        });
    }
}

#[test]
fn greedy() {
    lane::play::<Test<1>>(1, |mut world| {
        let who = world.start(Input::new(Case::Greedy, &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(b"ada", &[(3, None)]);
        assert!(world.one(who).poll.is_pending());
        world.land::<lane::Users>(b" lovelace", &[(9, DONE)]);
        let want = Ok(String::from("ada lovelace"));
        assert_eq!(world.one(who).poll, task::Poll::Ready(want));
    });
}

#[test]
fn back() {
    lane::play::<Test<1>>(1, |mut world| {
        use crate::lane::BACK;
        let who = world.start(Input::new(Case::Noted, &world.lab.work.host));
        let bytes = b"key=val;".to_vec();
        assert_eq!(world.take::<lane::Users>(), [(1, bytes)]);
        world.land::<lane::Users>(b"half", &[(4, None)]);
        assert!(world.one(who).poll.is_pending());
        world.home::<lane::Users>();
        world.land::<lane::Users>(b"", &[(0, Some(BACK))]);
        assert!(world.one(who).poll.is_pending());
        assert_eq!(world.take::<lane::Users>(), [(101, b"again".to_vec())]);
        world.land::<lane::Users>(b"whole", &[(5, DONE)]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("whole")))
        );
    });
}

struct Lacks<W>(marker::PhantomData<W>);

trait Lack {
    type Asks<'d>: ask::Asks<'d, Lent<'d>> + keep::Keep<'d, Lent<'d>>;
}

type Lent<'d> = lane::Host<'d, lane::Mail<Input<'d>, Result<String, lane::Bad>>>;

impl Lack for () {
    type Asks<'d> = ();
}

impl Lack for lane::Posts {
    type Asks<'d> = [lane::Place<'d, lane::Posts>; 1];
}

impl Lack for lane::Users {
    type Asks<'d> = [lane::Place<'d, lane::Users>; 0];
}

impl<L: Lack> lane::Game for Lacks<L> {
    type Input<'d>
        = Input<'d>
    where
        Self: 'd;
    type Out = Result<String, lane::Bad>;
    type Held<'d>
        = ()
    where
        Self: 'd;
    type Talk<'d>
        = lane::Talk<'d, L::Asks<'d>, Body<'d>, Write, { <Body as place::Make>::SIZE }, 100>
    where
        Self: 'd;
}

fn lacks<L: Lack>() {
    lane::play::<Lacks<L>>(1, |mut world| {
        let who = world.come(Input::new(Case::One, &world.lab.work.host));
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Err(lane::Bad::Full(0)))
        );
        assert_eq!(world.take::<lane::Users>(), []);
        assert_eq!(world.take::<lane::Posts>(), []);
    });
}

#[test]
fn nobody() {
    lacks::<()>();
    lacks::<lane::Posts>();
    lacks::<lane::Users>();
}

#[test]
fn ended() {
    let mut old = None;
    lane::play::<Test<1>>(1, |world| old = Some(world.lab.work.host.users.handle(0)));
    lane::play::<Test<1>>(1, |mut world| {
        let mut input = Input::new(Case::One, &world.lab.work.host);
        input.users = old.expect("handle");
        let who = world.come(input);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Err(lane::Bad::Full(0)))
        );
        world.leave(who);
        world.start(Input::new(Case::One, &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>().len(), 1);
    });
}

#[test]
fn large() {
    lane::play::<Test<2, 1, 8>>(1, |mut world| {
        let who = world.start(Input::new(Case::Pairs, &world.lab.work.host));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![]), (2, vec![])]);
        for _ in 0..2 {
            world.land::<lane::Users>(&[b'x'; 40], &[(40, DONE)]);
            let turn = world.one(who);
            assert!(turn.poll.is_pending());
            assert_eq!(turn.left, 8);
            world.home::<lane::Users>();
        }
        assert_eq!(world.take::<lane::Users>(), [(3, vec![]), (4, vec![])]);
        world.land::<lane::Users>(b"cd", &[(1, DONE), (1, DONE)]);
        assert_eq!(
            world.one(who).poll,
            task::Poll::Ready(Ok(String::from("80cd")))
        );
    });
}
