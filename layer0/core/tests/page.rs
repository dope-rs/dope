use dope::queue;
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;

pub mod common;

#[test]
fn idle() {
    use std::num::NonZeroU32;
    dope_test::Child::new("usage").lives();
    assert!(queue::Room::new(NonZeroU32::MAX, NonZeroU32::MAX).is_err());
}

#[test]
#[ignore = "child"]
fn usage() {
    use common::Pages;
    let before = Pages::now().0;
    let mut room = common::Setup::room::<{ 1 << 20 }, 65_536>();
    let mut page = room.pages().next().expect("page");
    assert_eq!(page.get()[0], 0);
    page.push(b"x").expect("first");
    let count = Pages::now().0 - before;
    assert!(count < 500, "{count} pages");
}

#[test]
fn window() {
    let mut room = common::Setup::room::<2, 16>();
    let mut page = room.pages().next().expect("page");
    page.push(b"hello").expect("hello");
    let mut input = page.input();
    assert_eq!(input.take(2), b"he");
    assert_eq!(input.at(), 2);
    assert_eq!(page.pack(), 13);
    assert_eq!(page.rest(), b"llo");
    assert_eq!(page.push(&[1; 14]), Err(ring::Full));
    page.push(&[1; 13]).expect("fits");
    page.restart(4);
    page.push(b"body").expect("body");
    page.prepend(b"hd: ").expect("head");
    assert_eq!(page.prepend(b"x"), Err(ring::Full));
    assert_eq!(page.as_ref(), b"hd: body");
    page.mark(8..13);
    assert_eq!(page.rest(), &[1; 5]);
}

#[test]
fn ends() {
    let mut room = common::Setup::room::<2, 16>();
    let mut page = room.pages().next().expect("page");
    page.push(b"out").expect("out");
    assert_eq!(page.push(&[0; 14]), Err(ring::Full));
    page.push(b"put++").expect("fits");
    assert_eq!(page.space().spare(), 8);
    page.input().take(3);
    assert_eq!(page.pack(), 11);
    assert_eq!(page.rest(), b"put++");
    page.space().rest()[..2].copy_from_slice(b"--");
    page.space().land(2);
    assert_eq!(page.rest(), b"put++--");
    page.restart(16);
    assert!(page.space().spare() == 0 && page.rest().is_empty());
    page.restart(0);
    assert_eq!(page.space().spare(), 16);
}

struct Swap;

impl queue::Start<play::Engine> for Swap {
    type Store = queue::Room;
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, play::Engine>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use dope::queue::Tag;
        let field = ring.lease::<Tag<1>>().expect("page field");
        let (_, mut pages) = room.lane(field);
        let mut out = pages.next().expect("first");
        let mut back = pages.next().expect("second");
        assert!(pages.next().is_none());
        let first = out.get().as_ptr();
        let next = back.get().as_ptr();
        assert_eq!(first.wrapping_add(out.size()), next);
        out.push(b"out").expect("out");
        back.push(b"in").expect("in");
        let mut back = back.into_bytes();
        out.swap(&mut back);
        assert!(out.rest().is_empty());
        out.mark(0..2);
        assert_eq!((out.get().as_ptr(), back.as_ptr()), (next, first));
        assert_eq!((out.rest(), &back[..3]), (&b"in"[..], &b"out"[..]));
        assert_eq!((out.size(), back.len()), (16, 16));
    }
}

#[test]
fn swap() {
    use dope_sys::ring::Plan;
    use dope_test::play::Net;
    const PLAN: Plan = common::Setup::plan::<2, 2, 1>();
    let _net = Net::new();
    queue::Ring::<play::Engine>::mount(&PLAN, &mut common::Setup::room::<2, 16>(), Swap)
        .expect("mount");
}

#[test]
fn bounds() {
    for (name, cause) in [
        ("mark", "17 of 16"),
        ("land", "11 of 10"),
        ("take", "7 of 6"),
    ] {
        dope_test::Child::new(name).dies(&format!("page {cause}"));
    }
}

#[test]
#[ignore = "child"]
fn mark() {
    let mut room = common::Setup::room::<2, 16>();
    let mut page = room.pages().next().expect("page");
    page.mark(0..17);
}

#[test]
#[ignore = "child"]
fn land() {
    let mut room = common::Setup::room::<2, 16>();
    let mut page = room.pages().next().expect("page");
    page.restart(6);
    page.space().land(11);
}

#[test]
#[ignore = "child"]
fn take() {
    let mut room = common::Setup::room::<2, 16>();
    let mut page = room.pages().next().expect("page");
    page.mark(0..6);
    page.input().take(7);
}
