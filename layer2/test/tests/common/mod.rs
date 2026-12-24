use dope::queue;
use dope_test::play;
use o3::proof::region;
use std::mem;

pub(super) struct Test<'d> {
    pub slot: queue::Slot<'d>,
    pub door: queue::Slot<'d>,
    pub last: queue::Slot<'d>,
    pub lane: queue::Lane<'d, queue::Tag<1>, queue::Page<'d>>,
    pub rows: queue::Loans<'d, queue::Tag<1>, queue::Page<'d>, queue::Pages<'d>>,
    pub front: queue::Half<'d, queue::Tag<1>, queue::Send>,
    pub tail: queue::Half<'d, queue::Tag<1>, queue::Recv>,
    pub peers: &'d mut [mem::MaybeUninit<queue::Peer>; 1],
}

struct Run<T>(T, play::Net);

pub(super) fn run(
    test: impl for<'d> FnOnce(&mut queue::Ring<'d, play::Engine>, play::Net, Test<'d>),
) -> queue::Room {
    use dope_sys::ring::{Depth, Plan};
    use std::num::NonZeroU32;
    const PLAN: Plan = Plan {
        entries: Depth::fixed::<4>(),
        returns: Depth::fixed::<8>(),
        files: NonZeroU32::new(4).expect("files"),
    };
    const COUNT: NonZeroU32 = NonZeroU32::new(2).expect("pages");
    const SIZE: NonZeroU32 = NonZeroU32::new(8).expect("size");
    let room = queue::Room::new(COUNT, SIZE).expect("room");
    let mut store = (room, [mem::MaybeUninit::uninit()]);
    let start = Run(test, play::Net::new());
    queue::Ring::<play::Engine>::mount(&PLAN, &mut store, start).expect("mount");
    store.0
}

pub(super) fn enter(ring: &mut queue::Ring<'_, play::Engine>) {
    use dope::timer::{Due, Tick};
    const NOW: Tick = {
        use dope_test::Clock;
        Clock::tick(0)
    };
    ring.enter(NOW, Due::PAST);
}

impl<T> queue::Start<play::Engine> for Run<T>
where
    T: for<'d> FnOnce(&mut queue::Ring<'d, play::Engine>, play::Net, Test<'d>),
{
    type Store = (queue::Room, [mem::MaybeUninit<queue::Peer>; 1]);
    type Bed<'d>
        = ()
    where
        Self: 'd;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, play::Engine>,
        _: region::Sprout<'d, ()>,
        (room, peers): &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        let Run(test, net) = self;
        let files = ring.files(3).expect("files");
        let field = ring.lease().expect("pages");
        let (lane, mut rows) = room.lane(field);
        let mut page = rows.next().expect("page");
        page.push(b"abc").expect("front");
        let (front, tail) = queue::Half::cut(page);
        let state = Test {
            slot: files.at(0),
            door: files.at(1),
            last: files.at(2),
            lane,
            rows,
            front,
            tail,
            peers,
        };
        test(ring, net, state);
    }
}
