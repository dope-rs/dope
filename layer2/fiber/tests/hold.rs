use dope_fiber::{
    ask::{self, hold},
    place,
};
use dope_test::alloc;
use std::{cell, marker};

pub mod lane;
pub mod stand;

#[global_allocator]
static ALLOC: alloc::Tracker = alloc::Tracker;

type Saved = cell::RefCell<Option<hold::Hold<lane::Users>>>;

enum Case<'d> {
    Keep,
    Plain,
    Beside(bool),
    Once,
    Many,
    Lost(u8),
    After,
    Fail(bool),
    Save(&'d Saved, bool),
    Drop(&'d Saved),
    Wake,
}

/// something that needs the held connection, and tells it when it is dropped
struct Guard<'h>(&'h hold::Hold<lane::Users>);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.wake();
    }
}

struct Job<'d>(marker::PhantomData<Case<'d>>);

impl<'d> place::Make for Job<'d> {
    type Input = (ask::Handle<lane::Users>, Case<'d>);
    type Output<'l>
        = ()
    where
        Self: 'l;

    async fn make<'l>((port, case): Self::Input, fiber: &'l mut dope_fiber::Frame)
    where
        Self: 'l,
    {
        use crate::lane::{Bad, Byte};
        use dope::timer::Span;
        use dope_fiber::{Await, Op, several::Join, time::sleep};
        use dope_manifold::desk::Miss;
        let limit = Span::ms(1);
        let lost = Bad::Miss(Miss::Lost);
        let fault = Bad::Miss(Miss::Long);
        match case {
            Case::Plain => {
                assert_eq!(port.ask(9, Byte).wait(fiber).await, Ok(9));
                return;
            }
            Case::Drop(saved) => {
                let old = saved.take().expect("saved");
                assert_eq!(old.ask(8, Byte).wait(fiber).await, Err(lost));
                drop(old);
                return;
            }
            Case::Fail(late) => {
                let keep = port.hold(1, 7, Byte).timeout(limit);
                assert_eq!(
                    keep.wait(fiber).await.err(),
                    Some(if late { Bad::Late } else { fault })
                );
                assert_eq!(port.ask(9, Byte).wait(fiber).await, Ok(9));
                return;
            }
            _ => {}
        }
        let (held, reply) = port.hold(1, 7, Byte).wait(fiber).await.expect("keep");
        assert_eq!(reply, 1);
        match case {
            Case::Keep => {
                for id in 2..=4 {
                    assert_eq!(held.ask(id, Byte).wait(fiber).await, Ok(id));
                }
            }
            Case::Beside(two) => {
                let reply = port.ask(3, Byte).timeout(limit).wait(fiber).await;
                assert_eq!(
                    reply,
                    if two {
                        Err(Bad::Late)
                    } else {
                        Err(Bad::Full(1))
                    }
                );
            }
            Case::Once => {
                let pair = (
                    held.ask(2, Byte).into_owned(),
                    held.ask(3, Byte).into_owned(),
                );
                assert_eq!(pair.join().wait(fiber).await, (Ok(2), Err(Bad::Full(1))));
            }
            Case::Many => {
                let asks = [2, 3, 4, 5].map(|id| held.ask(id, Byte).into_owned());
                let said: Vec<_> = asks.join().wait(fiber).await.collect();
                assert_eq!(said, [Ok(2), Ok(3), Ok(4), Err(Bad::Full(3))]);
                let asks = [6, 7].map(|id| held.ask(id, Byte).into_owned());
                for said in asks.join().wait(fiber).await {
                    assert_eq!(said.as_ref(), Err(&fault));
                }
                assert_eq!(held.ask(8, Byte).wait(fiber).await, Err(lost));
            }
            Case::Lost(when) => {
                if when == 0 {
                    sleep(limit).wait(fiber).await;
                } else {
                    let r = held.ask(2, Byte).timeout(limit).wait(fiber).await;
                    if when == 2 {
                        assert_eq!(r, Err(Bad::Late));
                        sleep(limit).wait(fiber).await;
                    } else {
                        assert_eq!(r, Err(fault));
                    }
                }
                let (other, _) = port.hold(3, 6, Byte).wait(fiber).await.expect("second");
                if when != 1 {
                    assert_eq!(
                        held.ask(4, Byte).wait(fiber).await,
                        Err(Bad::Miss(Miss::Long))
                    );
                }
                assert_eq!(held.ask(5, Byte).wait(fiber).await, Err(lost));
                assert_eq!(other.ask(6, Byte).wait(fiber).await, Ok(6));
            }
            Case::After => {
                assert_eq!(held.ask(2, Byte).wait(fiber).await, Ok(2));
                drop(held);
                assert_eq!(port.ask(3, Byte).wait(fiber).await, Ok(3));
                assert_eq!(port.ask(4, Byte).wait(fiber).await, Ok(4));
            }
            Case::Save(saved, live) => {
                saved.replace(Some(held));
                if live {
                    sleep(limit).wait(fiber).await;
                }
            }
            Case::Wake => {
                let pair = [Guard(&held), Guard(&held)];
                sleep(limit).wait(fiber).await;
                drop(pair);
                sleep(limit).wait(fiber).await;
            }
            _ => panic!("case"),
        }
    }
}

struct Task<const N: usize>;

impl<const N: usize> lane::Game for Task<N> {
    type Input<'d> = <Job<'d> as place::Make>::Input;
    type Out = ();
    type Held<'d> = Saved;
    type Talk<'d> = lane::Talk<
        'd,
        [lane::Place<'d, lane::Users>; N],
        Job<'d>,
        (),
        { <Job as place::Make>::SIZE },
        80,
    >;
}

#[test]
fn keeps() {
    lane::play::<Task<1>>(2, |mut world| {
        let port = world.lab.work.host.users.handle(0);
        let who = world.start((port, Case::Keep));
        world.reply(1);
        let other = world.come((port, Case::Plain));
        let [a, b] = world.turn(stand::ZERO) else {
            panic!("two turns")
        };
        assert_eq!([a.who, b.who], [other, who]);
        assert!(a.poll.is_pending() && b.poll.is_pending());
        for id in 2..=4 {
            world.reply(id);
            assert_eq!(world.one(who).poll.is_ready(), id == 4);
        }
        world.clean(7);
        world.reply(9);
        assert!(world.one(other).poll.is_ready());
    });
}

#[test]
fn back() {
    lane::play::<Task<1>>(1, |mut world| {
        use crate::lane::BACK;
        let who = world.start((world.lab.work.host.users.handle(0), Case::Keep));
        assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
        world.land::<lane::Users>(b"", &[(0, Some(BACK))]);
        assert!(world.one(who).poll.is_pending());
        world.clean(7);
        assert_eq!(world.take::<lane::Users>(), [(101, vec![])]);
        world.land::<lane::Users>(b"", &[(0, Some(1))]);
        for id in 2..=4 {
            assert!(world.one(who).poll.is_pending());
            world.reply(id);
        }
        assert!(world.one(who).poll.is_ready());
        world.clean(7);
    });
}

#[test]
fn allocs() {
    lane::play::<Task<1>>(1, |mut world| {
        for round in 0..9 {
            let who = world.come((world.lab.work.host.users.handle(0), Case::Keep));
            let mut allocs = world.one(who).allocs;
            for id in 1..=4 {
                world.reply(id);
                allocs += world.one(who).allocs;
            }
            world.clean(7);
            world.leave(who);
            assert_eq!(allocs, 2 * usize::from(round == 0), "round {round}");
        }
    });
}

#[test]
fn beside() {
    lane::play::<Task<1>>(1, |mut world| {
        let who = world.start((world.lab.work.host.users.handle(0), Case::Beside(false)));
        world.reply(1);
        assert!(world.one(who).poll.is_ready());
        world.clean(7);
    });
    lane::play::<Task<2>>(1, |mut world| {
        let who = world.start((world.lab.work.host.users.handle(0), Case::Beside(true)));
        world.reply(1);
        let turn = world.one(who);
        assert!(turn.poll.is_pending());
        assert_eq!(turn.left, 80);
        assert!(world.take::<lane::Users>().is_empty());
        assert!(world.at(who, dope_test::Clock::tick(2)).poll.is_ready());
        world.clean(7);
    });
}

#[test]
fn once() {
    lane::play::<Task<1>>(1, |mut world| {
        let who = world.start((world.lab.work.host.users.handle(0), Case::Once));
        world.reply(1);
        assert!(world.one(who).poll.is_pending());
        world.reply(2);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn many() {
    lane::play::<Task<3>>(1, |mut world| {
        let who = world.start((world.lab.work.host.users.handle(0), Case::Many));
        world.reply(1);
        assert!(world.one(who).poll.is_pending());
        let asked = world.take::<lane::Users>();
        assert_eq!(asked, [(2, vec![]), (3, vec![]), (4, vec![])]);
        for id in 2..=4 {
            world.land::<lane::Users>(b"", &[(0, Some(id))]);
            assert!(world.one(who).poll.is_pending());
        }
        let asked = world.take::<lane::Users>();
        assert_eq!(asked, [(6, vec![]), (7, vec![])]);
        world.lose();
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn lost() {
    for when in 0..3 {
        lane::play::<Task<2>>(1, |mut world| {
            let who = world.start((world.lab.work.host.users.handle(0), Case::Lost(when)));
            world.reply(1);
            assert!(world.one(who).poll.is_pending());
            if when != 0 {
                assert_eq!(world.take::<lane::Users>(), [(2, vec![])]);
            }
            if when == 2 {
                assert!(world.at(who, dope_test::Clock::tick(2)).poll.is_pending());
            }
            world.lose();
            let now = if when == 1 {
                stand::ZERO
            } else {
                dope_test::Clock::tick(4)
            };
            assert!(world.at(who, now).poll.is_pending());
            world.reply(3);
            assert!(world.one(who).poll.is_pending());
            world.reply(6);
            assert!(world.one(who).poll.is_ready());
            world.clean(6);
        });
    }
}

#[test]
fn after() {
    lane::play::<Task<1>>(1, |mut world| {
        use crate::lane::FAIL;
        let who = world.start((world.lab.work.host.users.handle(0), Case::After));
        world.reply(1);
        assert!(world.one(who).poll.is_pending());
        assert_eq!(world.take::<lane::Users>(), [(2, vec![])]);
        world.land::<lane::Users>(&[FAIL], &[(0, Some(2))]);
        assert!(world.one(who).poll.is_pending());
        world.reply(3);
        assert!(world.one(who).poll.is_pending());
        world.reply(4);
        assert!(world.one(who).poll.is_ready());
    });
}

#[test]
fn fails() {
    for stage in 0..3 {
        lane::play::<Task<1>>(1, |mut world| {
            let who = world.start((world.lab.work.host.users.handle(0), Case::Fail(stage != 0)));
            if stage != 1 {
                assert_eq!(world.take::<lane::Users>(), [(1, vec![])]);
            }
            let now = if stage == 0 {
                world.fail();
                stand::ZERO
            } else {
                dope_test::Clock::tick(2)
            };
            assert!(world.at(who, now).poll.is_pending());
            if stage == 2 {
                world.land::<lane::Users>(b"", &[(0, Some(1))]);
                world.pass();
            }
            if stage != 1 {
                world.clean(7);
            }
            world.reply(9);
            assert!(world.one(who).poll.is_ready());
        });
    }
}

#[test]
fn over() {
    for live in [false, true] {
        lane::play::<Task<1>>(if live { 2 } else { 1 }, |mut world| {
            let (port, saved) = (world.lab.work.host.users.handle(0), world.held);
            let who = world.start((port, Case::Save(saved, live)));
            world.reply(1);
            assert_eq!(world.one(who).poll.is_pending(), live);
            if !live {
                world.leave(who);
            }
            let other = world.come((port, Case::Drop(saved)));
            assert_eq!(other != who, live);
            assert!(world.one(other).poll.is_ready());
            if live {
                world.lab.net.at(who).bytes(b"x");
                assert!(world.one(who).poll.is_pending());
                assert!(world.take::<lane::Users>().is_empty());
            }
            world.leave(who);
            world.clean(7);
        });
    }
}

/// a drop on a held connection wakes its lane, without a question
#[test]
fn wakes() {
    lane::play::<Task<1>>(1, |mut world| {
        use dope_test::Ear;
        const LANE: u32 = 0;
        let who = world.start((world.lab.work.host.users.handle(0), Case::Wake));
        world.reply(1);
        assert!(world.one(who).poll.is_pending());
        world.pass();
        assert!(!Ear(world.lab.work.bell).is_rung(LANE));
        let turn = world.at(who, dope_test::Clock::tick(2));
        assert!(turn.poll.is_pending());
        assert!(Ear(world.lab.work.bell).is_rung(LANE));
        world.pass();
        assert!(!Ear(world.lab.work.bell).is_rung(LANE));
        assert!(world.take::<lane::Users>().is_empty());
        assert!(world.at(who, dope_test::Clock::tick(4)).poll.is_ready());
        world.clean(7);
    });
}
