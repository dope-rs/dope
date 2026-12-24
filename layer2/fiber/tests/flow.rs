use dope_fiber::{
    ask::{self, flow},
    place,
};
use dope_manifold::desk;
use std::{marker, pin, task};

pub mod lane;
pub mod stand;

struct Row;

impl<U: lane::Peer> flow::Piece<U> for Row {
    type Up = ask::Bare;
    type View<'l> = &'l [u8];
    type Owned = Vec<u8>;
    type Error = lane::Bad;

    fn size(bytes: &[u8]) -> Result<Option<usize>, lane::Bad> {
        match bytes.first() {
            Some(255) => Err(lane::Bad::Size),
            Some(&n) if n != 0 && usize::from(n) <= bytes.len() => Ok(Some(n.into())),
            _ => Ok(None),
        }
    }

    fn view(bytes: &[u8]) -> Result<&[u8], lane::Bad> {
        if bytes == [2, 255] {
            return Err(lane::Bad::View);
        }
        Ok(bytes)
    }

    fn to_owned(view: &[u8]) -> Result<Vec<u8>, lane::Bad> {
        Ok(view.to_vec())
    }

    fn end(reply: u8, rest: &[u8]) -> Result<(), lane::Bad> {
        match (reply, rest) {
            (0, []) | (7, [0, 9]) => Ok(()),
            _ => Err(lane::Bad::End),
        }
    }
}

struct Put;

impl dope_fiber::Op for Put {
    type Output = ();

    fn poll(self: pin::Pin<&mut Self>, turn: &mut dope_fiber::Turn<'_>) -> task::Poll<()> {
        assert!(turn.io.space.put(b"x").is_ok());
        task::Poll::Ready(())
    }
}

enum Case {
    Rows,
    Large,
    Ends(Result<(), lane::Bad>),
    View,
    Gone,
    Limit,
    Ready,
    Credit,
    Feed,
    Inside,
    Both,
    Blank,
    Back,
    Keeps(bool),
    Plain,
}

struct Job<'d>(marker::PhantomData<&'d ()>);

impl<'d> place::Make for Job<'d> {
    type Input = (Case, ask::Handle<lane::Users>, ask::Handle<lane::Feed>);
    type Output<'l>
        = ()
    where
        Self: 'l;

    async fn make<'l>((case, port, feed): Self::Input, fiber: &'l mut dope_fiber::Frame)
    where
        Self: 'l,
    {
        use crate::lane::Byte;
        use dope::timer::Span;
        use dope_fiber::{Await, several::TryJoin};
        let mut rows = port.flow(1, Row);
        match case {
            Case::Rows => {
                for n in (1..=30).cycle().take(40) {
                    let row = rows.next().wait(fiber).await.expect("row").expect("piece");
                    assert_eq!(row, &vec![n; n as usize]);
                }
                assert_eq!(rows.next().wait(fiber).await, Ok(None));
            }
            Case::Large => {
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[40; 40][..])));
                assert_eq!(
                    rows.next().wait(fiber).await,
                    Err(lane::Bad::Miss(desk::Miss::Long))
                );
            }
            Case::Back => {
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[1][..])));
                assert_eq!(
                    rows.next().wait(fiber).await,
                    Err(lane::Bad::Miss(desk::Miss::Lost))
                );
            }
            Case::Ends(want) => {
                if want.is_ok() {
                    assert_eq!(
                        rows.next().into_owned().wait(fiber).await,
                        Ok(Some(vec![1]))
                    );
                }
                assert_eq!(rows.next().wait(fiber).await, want.map(|()| None));
            }
            Case::View => {
                assert_eq!(rows.next().wait(fiber).await, Err(lane::Bad::View));
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[1][..])));
                let owned = rows.next().into_owned();
                assert_eq!(owned.wait(fiber).await, Err(lane::Bad::View));
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[2, 3][..])));
                assert_eq!(rows.next().wait(fiber).await, Ok(None));
            }
            Case::Gone => {
                use dope_fiber::Op;
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[1][..])));
                let trial = (rows.next(), port.ask(2, Byte)).try_join().into_owned();
                assert!(trial.now_or_never().wait(fiber).await.is_none());
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[2, 8][..])));
                drop(rows);
                assert_eq!(port.ask(3, Byte).wait(fiber).await, Ok(3));
                return;
            }
            Case::Limit => {
                let next = rows.next().timeout(Span::ms(1));
                assert_eq!(next.wait(fiber).await, Err(lane::Bad::Late));
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[2, 3][..])));
                assert_eq!(rows.next().wait(fiber).await, Ok(None));
            }
            Case::Ready => {
                use dope_fiber::{Op, several::Either, time::sleep};
                let first = rows.ready().select(sleep(Span::ms(1)));
                assert_eq!(first.wait(fiber).await, Either::Right(()));
                assert_eq!(rows.ready().wait(fiber).await, Ok(()));
                assert_eq!(rows.ready().wait(fiber).await, Ok(()));
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[2, 3][..])));
                assert_eq!(rows.ready().wait(fiber).await, Ok(()));
                assert_eq!(rows.next().wait(fiber).await, Ok(None));
                assert_eq!(rows.ready().wait(fiber).await, Ok(()));
            }
            Case::Credit => {
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[1][..])));
                Put.wait(fiber).await;
                for _ in 0..2 {
                    assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[1][..])));
                }
                use crate::stand::Count;
                assert_eq!(Count(0).wait(fiber).await, stand::ZERO.ns());
                assert_eq!(rows.next().wait(fiber).await, Ok(Some(&[40; 40][..])));
                assert_eq!(rows.next().wait(fiber).await, Ok(None));
            }
            Case::Feed => {
                let mut events = feed.flow(1, Row);
                for n in 0..6 {
                    assert_eq!(events.next().wait(fiber).await, Ok(Some(&[2, n][..])));
                }
                return;
            }
            Case::Inside => {
                let (held, _) = port.hold(2, 7, Byte).wait(fiber).await.expect("keep");
                let mut kept = held.flow(1, Row);
                assert_eq!(kept.next().wait(fiber).await, Ok(Some(&[1][..])));
                assert_eq!(kept.next().wait(fiber).await, Ok(None));
                assert_eq!(held.ask(3, Byte).wait(fiber).await, Ok(3));
                return;
            }
            Case::Keeps(is_whole) => {
                let mut kept = port.stream(1, 7, Row);
                assert_eq!(kept.next().wait(fiber).await, Ok(Some(&[1][..])));
                if is_whole {
                    assert_eq!(kept.next().wait(fiber).await, Ok(None));
                } else {
                    drop(kept);
                }
                assert_eq!(port.ask(3, Byte).wait(fiber).await, Ok(3));
                return;
            }
            Case::Plain => {
                assert_eq!(port.ask(9, Byte).wait(fiber).await, Ok(9));
                return;
            }
            Case::Blank => {
                let mut none = port.flow(0, Row);
                assert_eq!(none.next().wait(fiber).await, Ok(None));
                return;
            }
            Case::Both => {
                let pair = (rows.next(), port.ask(2, Byte));
                assert_eq!(pair.try_join().wait(fiber).await, Ok((Some(&[1][..]), 2)));
                let mut more = port.flow(3, Row);
                let pair = (rows.next(), more.next());
                assert_eq!(
                    pair.try_join().wait(fiber).await,
                    Ok((Some(&[2, 4][..]), Some(&[1][..])))
                );
                return;
            }
        }
        assert_eq!(rows.next().wait(fiber).await, Ok(None));
    }
}

type Places<'d> = (
    [lane::Place<'d, lane::Users>; 2],
    [lane::Place<'d, lane::Feed>; 1],
);
struct Test<const TX: usize>;

impl<const TX: usize> lane::Game for Test<TX> {
    type Input<'d> = <Job<'d> as place::Make>::Input;
    type Out = ();
    type Held<'d> = ();
    type Talk<'d> = lane::Talk<'d, Places<'d>, Job<'d>, (), { <Job as place::Make>::SIZE }, TX>;
}

fn play<const TX: usize>(case: Case, test: impl FnOnce(lane::World<'_, '_, Test<TX>>, u32)) {
    lane::play::<Test<TX>>(1, |mut world| {
        let host = &world.lab.work.host;
        let feed = host.feed.handle(1);
        let who = world.start((case, host.users.handle(0), feed));
        test(world, who);
    });
}

#[test]
fn rows() {
    for cut in [1, 7, 64] {
        play::<80>(Case::Rows, |mut world, who| {
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            let bytes: Vec<_> = (1..=30)
                .cycle()
                .take(40)
                .flat_map(|n| vec![n; n as usize])
                .collect();
            for part in bytes.chunks(cut) {
                use crate::lane::MORE;
                world.lab.net.at(1).bytes(&[&[MORE], part].concat());
                loop {
                    use dope_test::play::What;
                    let turn = world.one(who);
                    assert!(turn.poll.is_pending());
                    assert_eq!(turn.left, 80);
                    if world.lab.net.at(1).is_flying(What::Recv) {
                        break;
                    }
                }
            }
            world.land::<lane::Users>(b"", &[(0, Some(0))]);
            let turn = world.one(who);
            assert!(turn.poll.is_ready());
            assert_eq!(turn.left, 80);
        });
    }
}

#[test]
fn large() {
    play::<80>(Case::Large, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(&[40; 40], &[(40, None)]);
        assert!(world.one(who).poll.is_pending());
        world.home::<lane::Users>();
        world.land::<lane::Users>(&[41; 40], &[(40, None)]);
        let turn = world.one(who);
        assert!(turn.poll.is_ready());
        assert_eq!(turn.left, 80);
    });
}

#[test]
fn ends() {
    for (bytes, reply, want) in [
        (&[1, 0, 9][..], Some(7), Ok(())),
        (&[255], None, Err(lane::Bad::Size)),
        (&[0], Some(7), Err(lane::Bad::End)),
        (&[], None, Err(lane::Bad::Miss(desk::Miss::Long))),
    ] {
        play::<80>(Case::Ends(want), |mut world, who| {
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            if bytes.is_empty() {
                world.fail();
            } else {
                world.land::<lane::Users>(bytes, &[(bytes.len(), reply)]);
            }
            let turn = world.one(who);
            assert!(turn.poll.is_ready());
            assert_eq!(turn.left, 80);
        });
    }
}

#[test]
fn view() {
    play::<80>(Case::View, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        let bytes = [2, 255, 1, 2, 255, 2, 3];
        world.land::<lane::Users>(&bytes, &[(7, Some(0))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn back() {
    play::<80>(Case::Back, |mut world, who| {
        use crate::lane::BACK;
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(b"", &[(0, Some(BACK))]);
        assert!(world.one(who).poll.is_pending());
        assert_eq!(world.take::<lane::Users>(), [(101, vec![])]);
        world.land::<lane::Users>(&[1], &[(1, None)]);
        assert!(world.one(who).poll.is_pending());
        world.home::<lane::Users>();
        world.land::<lane::Users>(b"", &[(0, Some(BACK))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn gone() {
    play::<80>(Case::Gone, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(&[1, 2, 8, 1], &[(4, None)]);
        let turn = world.one(who);
        assert!(turn.poll.is_pending());
        assert_eq!(turn.left, 80);
        assert_eq!(world.take::<lane::Users>(), [(3, vec![])]);
        world.land::<lane::Users>(b"", &[(0, Some(1)), (0, Some(3))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn limit() {
    play::<80>(Case::Limit, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(&[2], &[(1, None)]);
        let late = dope_test::Clock::tick(2);
        assert!(world.at(who, late).poll.is_pending());
        world.home::<lane::Users>();
        world.land::<lane::Users>(&[3], &[(1, Some(0))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn ready() {
    play::<80>(Case::Ready, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        let late = dope_test::Clock::tick(2);
        assert!(world.at(who, late).poll.is_pending());
        world.land::<lane::Users>(&[2, 3], &[(2, Some(0))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn credit() {
    play::<1>(Case::Credit, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(&[1, 1, 1], &[(3, None)]);
        let turn = world.one(who);
        assert!(turn.poll.is_pending());
        assert_eq!(turn.left, 0, "a full window");
        world.home::<lane::Users>();
        world.land::<lane::Users>(&[40; 40], &[(40, Some(0))]);
        assert!(world.one(who).poll.is_ready());
        assert_eq!(world.lab.net.at(who).sent(usize::MAX), b"x");
    });
}

#[test]
fn endless() {
    play::<80>(Case::Feed, |mut world, who| {
        assert_eq!(world.take::<lane::Feed>(), [(1, vec![])]);
        for n in 0..6 {
            world.land::<lane::Feed>(&[2, n], &[(2, None)]);
            let turn = world.one(who);
            assert_eq!(turn.poll.is_ready(), n == 5);
            assert_eq!(turn.left, 80);
            world.home::<lane::Feed>();
        }
    });
}

#[test]
fn inside() {
    play::<80>(Case::Inside, |mut world, who| {
        world.reply(2);
        assert!(world.one(who).poll.is_pending());
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(&[1], &[(1, Some(0))]);
        assert!(world.one(who).poll.is_pending());
        world.reply(3);
        assert!(world.one(who).poll.is_ready());
        world.clean(7);
    });
}

#[test]
fn blank() {
    play::<80>(Case::Blank, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(0, vec![])]);
        world.lab.net.at(who).bytes(b"x");
        let turn = world.one(who);
        assert!(turn.poll.is_pending());
        assert_eq!(turn.left, 80);
        world.land::<lane::Users>(b"", &[(0, Some(0))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn both() {
    play::<80>(Case::Both, |mut world, who| {
        assert_eq!(world.take::<lane::Users>(), [(1, vec![]), (2, vec![])]);
        world.land::<lane::Users>(&[1, 2, 4], &[(3, Some(0))]);
        assert!(world.one(who).poll.is_pending());
        world.home::<lane::Users>();
        world.land::<lane::Users>(b"", &[(0, Some(2))]);
        assert!(world.one(who).poll.is_pending());
        assert_eq!(world.take::<lane::Users>(), [(3, vec![])]);
        world.land::<lane::Users>(&[1], &[(1, Some(0))]);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn stream() {
    for is_whole in [true, false] {
        lane::play::<Test<80>>(2, |mut world| {
            let host = &world.lab.work.host;
            let port = host.users.handle(0);
            let feed = host.feed.handle(1);
            let who = world.start((Case::Keeps(is_whole), port, feed));
            assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            let other = world.start((Case::Plain, port, feed));
            assert!(world.take::<lane::Users>().is_empty());
            world.land::<lane::Users>(&[1], &[(1, None)]);
            assert!(world.one(who).poll.is_pending());
            if is_whole {
                assert!(world.take::<lane::Users>().is_empty());
            }
            world.land::<lane::Users>(b"", &[(0, Some(0))]);
            if is_whole {
                assert!(world.one(who).poll.is_pending());
            } else {
                world.pass();
            }
            world.clean(7);
            assert_eq!(world.take::<lane::Users>(), [(9, vec![]), (3, vec![])]);
            world.land::<lane::Users>(b"", &[(0, Some(9)), (0, Some(3))]);
            let turns = world.turn(stand::ZERO);
            assert_eq!(turns.len(), 2);
            assert!(turns.iter().all(|said| said.poll.is_ready()));
            assert!(
                [who, other]
                    .iter()
                    .all(|id| turns.iter().any(|said| said.who == *id))
            );
        });
    }
}
