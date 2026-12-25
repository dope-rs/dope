use dope::{queue, timer};
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;

pub mod common;

type Left = queue::Tag<1>;
type Right = queue::Tag<2>;

const PLAN: ring::Plan = common::Setup::plan::<4, 8, 5>();

struct Rights(play::Net);

impl<K: ring::raw::Kernel> queue::Start<K> for Rights {
    type Store = ();
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (): &'d mut (),
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use crate::common::{End, NOW};
        use dope::{
            queue::{One, Poll, Shut, Two, Zero},
            timer::Due,
        };
        use dope_test::play::What;

        assert!(ring.lease::<Left>().is_some() && ring.lease::<Left>().is_none());
        assert!(ring.lease::<Right>().is_some());
        let files = ring.files(3).expect("places");
        assert!(ring.files(2).is_none());
        let (slot, still, other) = (files.at(0), files.at(1), files.at(2));
        let last = ring.files(1).expect("the last place").at(0);
        assert_ne!(last, other);

        let _ = common::Setup::slots::<One>(ring).ask::<Poll, Left>(slot, 7);
        ring.enter(NOW, Due::PAST);
        self.0.at(1).done(What::Poll);
        let mut batch = End::wait(ring);
        let Err(event) = batch.front().expect("landed").once::<Right, Poll>() else {
            panic!("another field took it")
        };
        let Err(event) = event.once::<Left, Shut>() else {
            panic!("another kind took it")
        };
        let (poll, _) = event
            .once::<Left, Poll>()
            .ok()
            .expect("pending poll on the left");
        assert!(matches!(poll.read(), (7, Ok(()), _)));
        let _ = common::Setup::slots::<One>(ring).ask::<Shut, Right>(other, 8);
        assert!(matches!(
            End::land(End::wait(ring).once::<Right, Shut>()).read(),
            (8, Ok(()), _)
        ));

        let _ = common::Setup::slots::<One>(ring).ask::<Poll, Left>(slot, 9);
        End::ask(ring, slot);
        assert!(matches!(
            End::land(End::wait(ring).once::<Left, Poll>()).read(),
            (9, Ok(()), _)
        ));
        End::over(ring);

        for gone in [slot, other] {
            assert!(!ring.is_full::<Two>());
            common::Setup::slots::<One>(ring).close(gone);
        }
        for cut in [still, last] {
            assert_eq!(ring.is_full::<Two>(), cut == last);
            common::Setup::slots::<One>(ring).reset(cut);
        }
        assert!(ring.is_full::<One>() && ring.room::<One>().is_err());
        assert!(ring.room::<Zero>().is_ok() && ring.batch::<One>().front().is_none());

        let mut last = ring.now();
        for _ in 0..1000 {
            let now = ring.now();
            assert!(now.ns() > last.ns());
            last = now;
        }
        ring.enter(last, Due::PAST);
        assert!(!ring.is_full::<Two>());
    }
}

struct Clock;

impl<K: ring::raw::Kernel> queue::Start<K> for Clock {
    type Store = ();
    type Bed<'d> = ();
    type Out = timer::Tick;

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (): &'d mut (),
        (): &'d mut (),
    ) -> timer::Tick
    where
        Self: 'd,
    {
        ring.now()
    }
}

/// the hour of a real ring is the system's
#[test]
fn clock() {
    use native::Engine;
    use std::{thread::sleep, time::Duration};
    let read = || queue::Ring::<Engine>::mount(&PLAN, &mut (), Clock).expect("mount a ring");
    let first = read();
    sleep(Duration::from_millis(20));
    assert!(read().since(first).get() >= 20);
}

#[test]
fn rights() {
    use dope_test::play::Engine;
    let run = Rights(play::Net::new());
    queue::Ring::<Engine>::mount(&PLAN, &mut (), run).expect("mount played ring");
}
