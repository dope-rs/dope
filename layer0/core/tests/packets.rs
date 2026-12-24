use dope::queue;
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;

pub mod common;
pub mod sealed;

const PLAN: ring::Plan = common::Setup::plan::<4, 8, 2>();

enum Run {
    Front,
    Live,
    Play(play::Net),
}

fn step<'d, K: ring::raw::Kernel, const N: usize>(
    ring: &mut queue::Ring<'d, K>,
    pool: &mut queue::Pool<'d, queue::Tag<1>, N>,
) -> queue::Step<'d, queue::Tag<1>> {
    pool.land(common::End::land(
        common::End::wait(ring).once::<queue::Tag<1>, queue::Inbox>(),
    ))
    .0
}

fn more<'d>(step: queue::Step<'d, queue::Tag<1>>) -> queue::Packet<'d, queue::Tag<1>> {
    let queue::Step::More(packet) = step else {
        panic!("expected packet");
    };
    assert_eq!(packet.note, 9);
    packet
}

fn dry(step: queue::Step<'_, queue::Tag<1>>) {
    use dope_sys::{kernel::Error, ring::Inbound};
    let queue::Step::Last(9, Err(Inbound::Empty(code))) = step else {
        panic!("expected empty pool");
    };
    assert_eq!(code, Error::ENOBUFS);
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut Self::Store,
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use dope::queue::{One, Torn};
        use std::{
            net::{SocketAddr, UdpSocket},
            os::fd::AsFd,
        };

        let files = ring
            .files(if let Self::Front = self { 2 } else { 1 })
            .expect("socket slots");
        let slot = files.at(0);
        let field = ring.lease::<queue::Tag<1>>().expect("field");
        let local = SocketAddr::from(([127, 0, 0, 1], 0));
        if let Self::Front = self {
            use dope_sys::ring::Full;
            let (lane, pages) = room.lane(field);
            let mut pool = queue::Pool::<_, 2>::open(lane, ring).expect("register two pages");
            for (page, base) in pages.zip([0, 16]) {
                assert!(pool.give(page, base).is_none());
            }
            let first = b"before";
            let last = b"abcdefgh";
            let head = dope_sys::ring::HEAD;
            let socket = UdpSocket::bind(local).expect("bind receiver");
            let peer = UdpSocket::bind(local).expect("bind sender");
            ring.install(slot, socket.as_fd())
                .expect("install receiver");
            let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 0);
            let [earlier, mut page] = [first.as_slice(), last].map(|part| {
                peer.send_to(part, socket.local_addr().expect("destination address"))
                    .expect("send completion");
                let queue::Step::More(packet) = step(ring, &mut pool) else {
                    panic!("missing datagram");
                };
                assert_eq!(
                    packet.from.expect("complete source address").into_std(),
                    peer.local_addr().expect("sender address")
                );
                packet.page
            });
            assert_eq!(earlier.rest(), first);
            assert_eq!(page.rest(), last);
            page.prepend(earlier.rest())
                .expect("first datagram fits the prefix");
            assert_eq!(page.rest(), b"beforeabcdefgh");
            assert_eq!(page.input().at(), head + 10);
            assert_eq!(page.push(&[0; 10]), Err(Full));
            let extra = [0; 11 + dope_sys::ring::HEAD];
            assert_eq!(page.prepend(&extra[..head + 11]), Err(Full));
            assert_eq!(page.rest(), b"beforeabcdefgh");
            page.prepend(&extra[..head + 10])
                .expect("fill remaining prefix");
            assert_eq!(page.input().at(), 0);
            return;
        }
        if let Self::Play(net) = self {
            use common::NOW;
            use dope::{queue::Half, timer::Due};
            use dope_test::play::What;
            let (lane, mut pages) = room.lane(field);
            let mut pool = queue::Pool::<_, 2>::open(lane, ring).expect("pool");
            let mut page = pages.next().expect("output");
            page.push(b"abcd").expect("datagrams");
            let (front, tail) = Half::cut(page);
            let _ = front.submit(common::Setup::slots::<One>(ring), slot);
            ring.enter(NOW, Due::PAST);
            assert_eq!(net.at(1).sent(usize::MAX), b"abcd");
            let mut batch = common::End::wait(ring);
            let event = batch.front().expect("landed");
            let Err(event) = event.once::<queue::Tag<1>, queue::Inbox>() else {
                panic!("send taken for a datagram");
            };
            let landed = event.once::<queue::Tag<1>, queue::Send>();
            let receipt = landed.ok().expect("send completion").0;
            let (front, sent, _) = Half::land(&pool.lane, receipt);
            assert_eq!(sent, Ok(4));
            assert!(pool.give(front.join(tail, &pool.lane), 16).is_none());
            assert!(pool.give(pages.next().expect("second"), 16).is_none());
            for (value, lost) in [(-5, true), (0, false)] {
                let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 3);
                ring.enter(NOW, Due::PAST);
                let flags = net.mail(1).buffer();
                net.at(1).answer(What::Listen, value, flags);
                let queue::Step::Last(note, page) = step(ring, &mut pool) else {
                    panic!("a lie that goes on");
                };
                assert_eq!((note, page.is_err()), (3, lost));
                assert!(!matches!(page, Ok(Some(_))));
            }
            let from = SocketAddr::from(([127, 0, 0, 1], 1234));
            for pair in [b"ab", b"cd"] {
                use libc::ENOBUFS;
                let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 9);
                ring.enter(NOW, Due::PAST);
                for byte in pair {
                    use dope_sys::socket::addr::Internet;
                    net.mail(1).packet(Some(Internet::from(&from)), &[*byte]);
                }
                net.at(1).fail(What::Listen, ENOBUFS);
                for byte in pair {
                    let packet = more(step(ring, &mut pool));
                    assert_eq!(packet.page.rest(), [*byte]);
                    assert_eq!(packet.from.expect("sender").into_std(), from);
                    assert!(pool.give(packet.page, 16).is_none());
                }
                dry(step(ring, &mut pool));
            }
            return;
        }

        let (lane, pages) = room.lane(field);
        let mut pool = queue::Pool::<_, 4>::open(lane, ring).expect("pool");
        for page in pages {
            assert!(pool.give(page, 0).is_none());
        }
        let socket = UdpSocket::bind(local).expect("socket");
        let peer = UdpSocket::bind(local).expect("peer");
        ring.install(slot, socket.as_fd()).expect("install");
        let to = socket.local_addr().expect("target");
        let from = peer.local_addr().expect("source");
        let data = [b"a".as_slice(), b"two", b"three"];
        for bytes in data.into_iter().chain([[7; 100].as_slice(), b""]) {
            assert_eq!(peer.send_to(bytes, to).expect("send"), bytes.len());
        }
        let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 9);
        for bytes in data {
            let packet = more(step(ring, &mut pool));
            assert_eq!(packet.page.rest(), bytes);
            assert_eq!(packet.from.expect("sender").into_std(), from);
        }
        let long = more(step(ring, &mut pool));
        assert_eq!(long.from, Err(Torn::Long));
        assert_eq!(long.page.rest(), [7; 20]);
        dry(step(ring, &mut pool));

        assert!(pool.give(long.page, 0).is_none());
        let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 9);
        let empty = match step(ring, &mut pool) {
            queue::Step::Last(9, Ok(Some(packet))) => packet,
            step => {
                let packet = more(step);
                dry(crate::step(ring, &mut pool));
                packet
            }
        };
        assert!(empty.page.rest().is_empty());
        assert_eq!(empty.from.expect("sender").into_std(), from);
    }
}

fn run<K: ring::raw::Kernel, const S: u32>(test: Run) {
    let mut room = common::Setup::room::<4, S>();
    queue::Ring::<K>::mount(&PLAN, &mut room, test).expect("mount");
}

#[test]
fn front() {
    let plan = common::Setup::plan::<4, 8, 3>();
    let mut room = common::Setup::room::<2, { 24 + dope_sys::ring::HEAD as u32 }>();
    queue::Ring::<native::Engine>::mount(&plan, &mut room, Run::Front).expect("mount native ring");
    queue::Ring::<sealed::Engine>::mount(&plan, &mut room, Run::Front).expect("mount poll ring");
    queue::Ring::<native::Polled<native::Look>>::mount(&plan, &mut room, Run::Front).expect("look");
    queue::Ring::<native::Polled<native::Sleep>>::mount(&plan, &mut room, Run::Front)
        .expect("sleep");
}

#[test]
fn packets() {
    use libc::EFAULT;
    run::<native::Engine, 64>(Run::Live);
    run::<sealed::Engine, 64>(Run::Live);
    run::<native::Polled<native::Look>, 64>(Run::Live);
    run::<native::Polled<native::Sleep>, 64>(Run::Live);
    let cause = format!("errno {EFAULT}");
    for name in ["native", "posix"] {
        use dope_test::Child;
        Child::new(name).dies(&cause);
    }
}

#[test]
#[ignore = "child"]
fn native() {
    run::<native::Engine, 40>(Run::Live);
}

#[test]
#[ignore = "child"]
fn posix() {
    run::<sealed::Engine, 40>(Run::Live);
}

#[test]
fn played() {
    use dope_test::play::Engine;
    run::<Engine, 64>(Run::Play(play::Net::new()));
}
