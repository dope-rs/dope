use dope::queue;
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::mem;

pub mod common;
pub mod sealed;

const PLAN: ring::Plan = common::Setup::plan::<32, 64, 33>();

enum Run {
    Serve,
    Count,
    Early,
    /// the kernel names these pages, but the pool gave out only the first
    Liar(play::Net, [u32; 2]),
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = (queue::Room, queue::Room);
    type Bed<'d> = [mem::MaybeUninit<queue::Peer>; 1];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (room, other): &'d mut Self::Store,
        peer: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use common::{End, NOW};
        use dope::{
            queue::{Accept, Half, Inbox, One, Pool, Recv, Step, Tag, Two},
            timer::Due,
        };
        use std::{
            io::{Read, Write},
            net::TcpStream,
            os::fd::AsFd,
        };

        let field = ring.lease::<Tag<1>>().expect("pool");
        if let Self::Count = self {
            let (lane, _) = room.lane(field);
            assert!(Pool::<_, 32_768>::open(lane, ring).is_ok());
            return;
        }

        let (lane, mut rows) = room.lane(field);
        let mut pool = Pool::<_, 2>::open(lane, ring).expect("table");
        let field = ring.lease::<Tag<2>>().expect("other");
        let files = ring.files(32).expect("places");
        let (door, slot) = (files.at(0), files.at(31));
        if let Self::Liar(net, ids) = self {
            for page in rows.by_ref().take(1) {
                assert!(pool.give(page, 0).is_none());
            }
            for id in ids {
                use dope_sys::ring::raw::BUFFER;
                use dope_test::play::What;
                let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 0);
                ring.enter(NOW, Due::PAST);
                let flags = BUFFER | id << u16::BITS;
                net.at(32)
                    .answer(What::Listen, dope_sys::ring::HEAD as i32, flags);
                let (Step::Last(_, packet), _) =
                    pool.land(End::land(End::wait(ring).once::<Tag<1>, Inbox>()))
                else {
                    panic!("a lie that goes on")
                };
                let _ = packet.expect("landed").expect("packet");
            }
            return;
        }

        if let Self::Early = self {
            use std::net::UdpSocket;
            let socket = UdpSocket::bind("127.0.0.1:0").expect("socket");
            let client = UdpSocket::bind("127.0.0.1:0").expect("client");
            let to = socket.local_addr().expect("address");
            ring.install(slot, socket.as_fd()).expect("install");
            for page in rows.by_ref().take(2) {
                assert!(pool.give(page, 0).is_none());
            }
            let third = pool.give(rows.next().expect("third"), 0).expect("full");
            let mut held = [third, rows.next().expect("fourth")];
            let _ = pool.listen(common::Setup::slots::<One>(ring), slot, 5);
            for turn in 0..1000 {
                use dope::queue::Packet;
                use std::mem::replace;
                let byte = [turn as u8];
                client.send_to(&byte, to).expect("byte");
                let (Step::More(Packet { page, .. }), _) =
                    pool.land(End::land(End::wait(ring).once::<Tag<1>, Inbox>()))
                else {
                    panic!("ended")
                };
                assert_eq!(page.rest(), byte);
                assert_eq!(pool.lane.index(&page), turn % 4);
                let next = replace(&mut held[turn as usize % 2], page);
                assert!(pool.give(next, 0).is_none());
            }
            return;
        }

        let common::Setup { listener, at: addr } = common::Setup::door();
        ring.install(door, listener.as_fd()).expect("install");
        let (peers, mut names) = ring
            .lease::<Tag<3>>()
            .expect("peers")
            .lane(peer, [queue::Peer::BLANK].into_iter());
        let row = names.next().expect("peer");
        let (flight, _) = row.submit::<Accept, _>(common::Setup::slots::<One>(ring), (door, slot));
        let mut client = TcpStream::connect(addr).expect("connect");
        let (row, accepted, _) = peers.settle(End::done(flight, End::wait(ring).once()));
        accepted.expect("accept");

        let (mut front, tail) = Half::cut(rows.next().expect("page"));
        let _ = tail.submit(common::Setup::slots::<One>(ring), slot);
        ring.enter(NOW, Due::PAST);
        client.write_all(b"one ").expect("one");
        let mut batch = End::wait(ring);
        let Err(done) = batch.front().expect("landed").once::<Tag<1>, queue::Send>() else {
            panic!("recv taken as send")
        };
        let (tail, read, _) = Half::land(
            &pool.lane,
            done.once::<Tag<1>, Recv>()
                .ok()
                .expect("receive completion")
                .0,
        );
        assert_eq!((read, front.get()), (Ok(4), &b""[..]));
        let page = front.join(tail, &pool.lane);
        assert_eq!(page.rest(), b"one ");

        let tail;
        (front, tail) = Half::cut(page);
        let (lane, mut send) = other.lane(field);
        let mut out = send.next().expect("output");
        out.push(front.input().take(4)).expect("copy");
        let (head, mut back) = Half::cut(out);
        let (_, slots) = tail.submit(common::Setup::slots::<Two>(ring), slot);
        let _ = head.submit(slots, slot);
        ring.enter(NOW, Due::PAST);
        back.space().rest()[..4].copy_from_slice(b"more");
        back.space().land(4);
        client.write_all(b"two").expect("two");
        let (mut read, mut sent) = (None, None);
        while read.is_none() || sent.is_none() {
            if let Some((landed, _)) = End::wait(ring).once::<Tag<1>, Recv>() {
                let (tail, count, _) = Half::land(&pool.lane, landed);
                assert_eq!(count, Ok(3));
                read = Some(tail);
            } else {
                let (head, count, _) = Half::land(
                    &lane,
                    End::land(End::wait(ring).once::<Tag<2>, queue::Send>()),
                );
                assert_eq!(count, Ok(4));
                sent = Some(head);
            }
        }
        let page = front.join(read.expect("read"), &pool.lane);
        assert_eq!(page.rest(), b"two");
        let head = sent.expect("sent");
        assert_eq!(head.join(back, &lane).rest(), b"more");
        let mut bytes = [0; 4];
        client.read_exact(&mut bytes).expect("sent");
        assert_eq!(&bytes, b"one ");

        let (front, tail) = Half::cut(page);
        let _ = tail.submit(common::Setup::slots::<One>(ring), slot);
        ring.enter(NOW, Due::PAST);
        End::ask(ring, slot);
        let (tail, gone, _) = Half::land(
            &pool.lane,
            End::land(End::wait(ring).once::<Tag<1>, Recv>()),
        );
        assert_eq!(gone, Ok(0));
        End::over(ring);
        let (flight, _) =
            row.submit::<Accept, _>(common::Setup::slots::<Two>(ring).close(slot), (door, slot));
        let second = TcpStream::connect(addr).expect("second");
        let (row, accepted, _) = peers.settle(End::done(flight, End::wait(ring).once()));
        accepted.expect("reuse");
        assert_eq!(
            row.address().expect("peer").into_std(),
            second.local_addr().expect("address")
        );
        drop(second);
        let (_front, tail) = Half::cut(front.join(tail, &pool.lane));
        let _ = tail.submit(common::Setup::slots::<One>(ring), slot);
        let (_, end, _) = Half::land(
            &pool.lane,
            End::land(End::wait(ring).once::<Tag<1>, Recv>()),
        );
        assert_eq!(end, Ok(0));
    }
}

fn run<K: ring::raw::Kernel, const N: u32>(run: Run) {
    const SIZE: u32 = dope_sys::ring::HEAD as u32 + 16;
    let room = common::Setup::room::<N, SIZE>();
    let other = common::Setup::room::<2, SIZE>();
    queue::Ring::<K>::mount(&PLAN, &mut (room, other), run).expect("mount");
}

#[test]
fn serve() {
    run::<native::Engine, 2>(Run::Serve);
}

#[test]
fn posix() {
    run::<sealed::Engine, 2>(Run::Serve);
}

#[test]
fn polled() {
    run::<native::Polled<native::Look>, 2>(Run::Serve);
    run::<native::Polled<native::Sleep>, 2>(Run::Serve);
}

#[test]
fn count() {
    run::<native::Engine, 32_769>(Run::Count);
    run::<sealed::Engine, 32_769>(Run::Count);
    run::<native::Polled<native::Look>, 32_769>(Run::Count);
}

#[test]
fn early() {
    run::<native::Engine, 4>(Run::Early);
    run::<sealed::Engine, 4>(Run::Early);
    run::<native::Polled<native::Look>, 4>(Run::Early);
    run::<native::Polled<native::Sleep>, 4>(Run::Early);
}

#[test]
fn liar() {
    for name in ["wrong", "twice"] {
        use dope_test::Child;
        Child::new(name).dies("page was not given");
    }
}

#[test]
#[ignore = "child"]
fn wrong() {
    run::<play::Engine, 2>(Run::Liar(play::Net::new(), [0, 1]));
}

#[test]
#[ignore = "child"]
fn twice() {
    run::<play::Engine, 2>(Run::Liar(play::Net::new(), [0, 0]));
}
