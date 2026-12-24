use dope::{datagram, queue};
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::{mem, net, num, time};

pub mod common;
pub mod sealed;

const ONE: datagram::Quic = datagram::Quic {
    count: num::NonZeroU16::MIN,
    ahead: 0,
};

enum Run {
    Relay,
    Play(play::Net),
}

fn packet<'d, K: ring::raw::Kernel, const N: usize>(
    ring: &mut queue::Ring<'d, K>,
    pool: &mut queue::Pool<'d, queue::Tag<1>, N>,
) -> queue::Packet<'d, queue::Tag<1>> {
    use dope::queue::{Inbox, Step};
    let (Step::More(packet), _) = pool.land(common::End::land(
        common::End::wait(ring).once::<queue::Tag<1>, Inbox>(),
    )) else {
        panic!("early end");
    };
    packet
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = [mem::MaybeUninit<queue::Group<'d, queue::Tag<1>>>; 2];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut queue::Room,
        bed: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope_sys::{ring::Packet, socket::addr::Internet};
        use std::os::fd::AsFd as _;

        let slot = ring.files(1).expect("file").at(0);
        let field = ring.lease::<queue::Tag<1>>().expect("pages");
        let (page, mut pages) = room.lane(field);
        let mut pool = queue::Pool::<_, 8>::open(page, ring).expect("register receive pool");
        let field = ring.lease::<queue::Tag<2>>().expect("groups");
        let (lane, mut rows) = field.lane(bed, [const { queue::Group::BLANK }; 2].into_iter());
        let mut row = rows.next().expect("group");
        let local = net::SocketAddr::from(([127, 0, 0, 1], 0));
        if let Self::Play(kernel) = self {
            use std::mem::swap;
            let to = Internet::from(&net::SocketAddr::from(([127, 0, 0, 1], 1234)));
            let mut other = rows.next().expect("other");
            for data in [b"abcd", b"efgh"] {
                let mut page = pages.next().expect("full");
                page.push(data).expect("full segment fits");
                assert!(row.push(&to, page).is_none());
            }
            swap(&mut *row, &mut *other);
            assert!(pool.give(pages.next().expect("gap"), 0).is_none());
            let mut tail = pages.next().expect("tail");
            tail.push(b"ijk").expect("last segment fits");
            assert!(other.push(&to, tail).is_none());
            swap(&mut *row, &mut *other);
            let all = [b"abcd".as_slice(), b"efgh", b"ijk"];
            for (count, parts) in [(3, 2), (2, 1), (1, 1)] {
                use common::NOW;
                use dope::timer::Due;
                let (flight, _) =
                    row.submit::<queue::Packets, _>(common::Setup::slots::<queue::One>(ring), slot);
                ring.enter(NOW, Due::PAST);
                let batch = kernel.mail(1).batch(0, None);
                assert_eq!((batch.to, batch.parts), (to, parts));
                let packets = batch.packets.iter().map(|(_, packet)| packet.as_slice());
                assert!(packets.eq(all.into_iter().take(count)));
                let sent;
                (row, sent, _) =
                    lane.settle(common::End::done(flight, common::End::wait(ring).once()));
                assert_eq!(sent, Ok(all[..count].concat().len() as u32));
                assert!(row.pop().is_some());
            }
            return;
        }

        let (sockets, target) = ONE.bind(local).expect("bind relay socket");
        ring.install(slot, sockets[0].as_fd())
            .expect("install relay socket");
        let peer = net::UdpSocket::bind(local).expect("bind UDP peer");
        peer.connect(target).expect("connect UDP peer");
        peer.set_read_timeout(Some(time::Duration::from_secs(2)))
            .expect("limit UDP receive");
        let to = Internet::from(&peer.local_addr().expect("UDP peer address"));
        let mut spare = pages.next().expect("spare");
        spare.push(b"x").expect("spare byte fits");
        for page in pages {
            assert!(pool.give(page, 0).is_none());
        }
        let _ = pool.listen(common::Setup::slots::<queue::One>(ring), slot, 0);
        let data = [b"first".as_slice(), b"again", b"third", b"end"];
        for round in 1..=3 {
            for bytes in data {
                assert_eq!(peer.send(bytes).expect("send input datagram"), bytes.len());
            }
            for (i, bytes) in data.into_iter().enumerate() {
                let packet = packet(ring, &mut pool);
                let from = packet.from.expect("packet has a source address");
                assert_eq!(from, to);
                let mut page = packet.page;
                assert_eq!(page.rest(), bytes);
                page.owner = i as u32;
                page.prepend(&[round; 31]).expect("room for round prefix");
                assert!(row.push(&from, page).is_none());
            }
            spare = row.push(&to, spare).expect("short last segment");
            let (flight, _) =
                row.submit::<queue::Packets, _>(common::Setup::slots::<queue::One>(ring), slot);
            let sent;
            (row, sent, _) = lane.settle(common::End::done(flight, common::End::wait(ring).once()));
            assert_eq!(sent, Ok(3 * 36 + 34));
            for bytes in data {
                let mut buf = [0; 37];
                let len = peer.recv(&mut buf).expect("receive relayed datagram");
                assert_eq!(&buf[..31], &[round; 31]);
                assert_eq!(&buf[31..len], bytes);
            }
            for _ in data {
                let page = row.pop().expect("returned page");
                assert_eq!(&page.rest()[..31], &[round; 31]);
                assert_eq!(&page.rest()[31..], data[page.owner as usize]);
                assert!(pool.give(page, 0).is_none());
            }
            assert!(row.pop().is_none());
        }
        spare.mark(0..65_536);
        assert!(row.push(&to, spare).is_none());
        let (flight, _) =
            row.submit::<queue::Packets, _>(common::Setup::slots::<queue::One>(ring), slot);
        let (mut row, sent, _) =
            lane.settle(common::End::done(flight, common::End::wait(ring).once()));
        assert!(matches!(sent, Err(Packet::Large(_))));
        assert_eq!(row.pop().expect("large").rest().len(), 65_536);
    }
}

struct Mixed;

impl<K: ring::raw::Kernel> queue::Start<K> for Mixed {
    type Store = (queue::Room, queue::Room);
    type Bed<'d> = (
        [mem::MaybeUninit<queue::Page<'d>>; 5],
        [mem::MaybeUninit<queue::Group<'d, queue::Tag<1>>>; 1],
    );
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (come, gone): &'d mut Self::Store,
        (rows, groups): &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use std::os::fd::AsFd as _;

        let field = ring.lease::<queue::Tag<1>>().expect("pages");
        let (lane, mut pages) = field.lane(rows, come.pages().chain(gone.pages()));
        let mut pool = queue::Pool::<_, 2>::open(lane, ring).expect("register receive pool");
        for page in pages.by_ref().take(2) {
            assert!(pool.give(page, 0).is_none());
        }
        let field = ring.lease::<queue::Tag<2>>().expect("groups");
        let (lane, mut rows) = field.lane(groups, [queue::Group::BLANK].into_iter());
        let mut group = rows.next().expect("group");

        let slot = ring.files(1).expect("file").at(0);
        let local = net::SocketAddr::from(([127, 0, 0, 1], 0));
        let (sockets, target) = ONE.bind(local).expect("bind relay socket");
        ring.install(slot, sockets[0].as_fd())
            .expect("install relay socket");
        let peer = net::UdpSocket::bind(local).expect("bind UDP peer");
        peer.connect(target).expect("connect UDP peer");
        peer.set_read_timeout(Some(time::Duration::from_secs(2)))
            .expect("limit UDP receive");
        let _ = pool.listen(common::Setup::slots::<queue::One>(ring), slot, 0);
        peer.send(b"ask").expect("send request");
        let packet = packet(ring, &mut pool);
        let from = packet.from.expect("packet has a source address");
        for (byte, mut page) in (0..).zip(pages) {
            page.push(&[byte; 8]).expect("eight bytes fit");
            assert!(group.push(&from, page).is_none());
        }
        assert!(group.push(&from, packet.page).is_none());
        let (flight, _) =
            group.submit::<queue::Packets, _>(common::Setup::slots::<queue::One>(ring), slot);
        let (mut group, sent, _) =
            lane.settle(common::End::done(flight, common::End::wait(ring).once()));
        assert_eq!(sent, Ok(3 * 8 + 3));
        for bytes in [&[0; 8][..], &[1; 8], &[2; 8], b"ask"] {
            let mut buf = [0; 9];
            let len = peer.recv(&mut buf).expect("receive mixed segment");
            assert_eq!(&buf[..len], bytes);
        }
        let page = group.pop().expect("received page");
        assert_eq!(page.size(), dope_sys::ring::HEAD + 8);
        assert!(pool.give(page, 0).is_none());
        assert_eq!(group.pop().expect("written page").size(), 8);
    }
}

fn mixed<K: ring::raw::Kernel>() {
    let plan = common::Setup::plan::<4, 8, 2>();
    let mut rooms = (
        common::Setup::room::<2, { dope_sys::ring::HEAD as u32 + 8 }>(),
        common::Setup::room::<3, 8>(),
    );
    queue::Ring::<K>::mount(&plan, &mut rooms, Mixed).expect("mount");
}

fn run<K: ring::raw::Kernel, const N: u32, const S: u32>(test: Run) {
    let plan = common::Setup::plan::<4, 8, 2>();
    let mut room = common::Setup::room::<N, S>();
    queue::Ring::<K>::mount(&plan, &mut room, test).expect("mount");
}

#[test]
fn relay() {
    run::<native::Engine, 9, 65_536>(Run::Relay);
}

#[test]
fn posix() {
    run::<sealed::Engine, 9, 65_536>(Run::Relay);
}

#[test]
fn polled() {
    run::<native::Polled<native::Look>, 9, 65_536>(Run::Relay);
    run::<native::Polled<native::Sleep>, 9, 65_536>(Run::Relay);
}

#[test]
fn played() {
    use dope_test::play::Engine;
    run::<Engine, 4, 4>(Run::Play(play::Net::new()));
}

#[test]
fn sizes() {
    mixed::<native::Engine>();
    mixed::<sealed::Engine>();
    mixed::<native::Polled<native::Look>>();
    mixed::<native::Polled<native::Sleep>>();
}
