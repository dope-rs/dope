use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::{mem, time};

pub mod common;
pub mod sealed;

#[derive(Clone, Copy)]
enum Run {
    Reset,
    Unix,
}

const WAIT: Option<time::Duration> = Some(time::Duration::from_secs(3));

fn land<'d, K: ring::raw::Kernel>(
    lane: &queue::Lane<'d, queue::Tag<2>, queue::Page<'d>>,
    ring: &mut queue::Ring<'d, K>,
) -> (
    queue::Half<'d, queue::Tag<2>, queue::Send>,
    Result<u32, ring::Transfer>,
) {
    let (front, sent, _) = queue::Half::land(
        lane,
        common::End::land(common::End::wait(ring).once::<queue::Tag<2>, queue::Send>()),
    );
    (front, sent)
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = (queue::Room, Vec<u8>);
    type Bed<'d> = [mem::MaybeUninit<queue::Peer>; 1];
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (room, data): &'d mut Self::Store,
        peers: &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use common::NOW;
        use dope::{
            queue::{Accept, One, Two, Zero},
            timer::Due,
        };
        use dope_sys::socket::option::Kind;
        use libc::{ECONNRESET, SO_RCVBUF, SO_SNDBUF, SOL_SOCKET};
        use std::{io::Read as _, net::TcpStream, os::fd::AsFd as _};

        let files = ring.files(2).expect("files");
        let (slot, door) = (files.at(0), files.at(1));

        if let Self::Unix = self {
            use std::os::unix::net::UnixStream;
            let (ours, mut peer) = UnixStream::pair().expect("Unix stream pair");
            ring.install(slot, ours.as_fd())
                .expect("install Unix stream");
            drop(ours);
            common::Setup::slots::<Two>(ring).reset(slot).close(slot);
            ring.enter(NOW, Due::PAST);
            while let Some(event) = ring.batch::<Zero>().front() {
                let _ = event.stray();
            }
            assert_eq!(peer.read(&mut [0]).expect("observe Unix EOF"), 0);
            return;
        }

        let listener = common::Setup::door();
        let (server, mut peer) = listener.pair();
        peer.set_read_timeout(WAIT).expect("limit peer read");
        Kind::set(server.as_fd(), SOL_SOCKET, SO_SNDBUF, &[4096]).expect("set send buffer");
        ring.install(slot, server.as_fd()).expect("install sender");
        drop(server);
        Kind::set(peer.as_fd(), SOL_SOCKET, SO_RCVBUF, &[4096]).expect("set receive buffer");
        ring.install(door, listener.listener.as_fd())
            .expect("install listener");
        let field = ring.lease::<queue::Tag<2>>().expect("pages");
        let (lane, mut pages) = room.lane(field);
        let mut page = pages.next().expect("answer");
        page.push(data).expect("payload fits in a page");
        let mut sent = 0;
        let tail = loop {
            let (front, tail) = queue::Half::cut(page);
            let _ = front.submit(common::Setup::slots::<One>(ring), slot);
            ring.enter(NOW, Due::PAST);
            let _ = ring.batch::<Zero>().hand();
            if ring.batch::<Zero>().front().is_none() {
                break tail;
            }
            let (front, count) = land(&lane, ring);
            sent += count.expect("send before reset") as usize;
            page = front.join(tail, &lane);
        };
        assert!(sent > 0 && sent < data.len());

        let field = ring.lease::<queue::Tag<3>>().expect("peers");
        let (names, mut rows) = field.lane(peers, [queue::Peer::BLANK].into_iter());
        let row = rows.next().expect("peer");
        let mut client = TcpStream::connect(listener.at).expect("connect replacement");
        client
            .set_read_timeout(WAIT)
            .expect("limit replacement read");
        common::Setup::slots::<Two>(ring).reset(slot);
        common::End::ask(ring, slot);
        let (front, result) = land(&lane, ring);
        common::End::over(ring);
        let (flight, _) =
            row.submit::<Accept, _>(common::Setup::slots::<Two>(ring).close(slot), (door, slot));
        assert!(result.is_err());
        let (row, result, _) =
            names.settle(common::End::done(flight, common::End::wait(ring).once()));
        result.expect("accept into reused slot");
        assert_eq!(
            row.address().expect("accepted peer address").into_std(),
            client.local_addr().expect("replacement peer address")
        );
        let mut got = Vec::new();
        let end = peer.read_to_end(&mut got).err();
        let code = end.and_then(|cause| cause.raw_os_error());
        assert_eq!(code, Some(ECONNRESET), "peer reset");
        assert!(!got.is_empty() && got.len() <= sent);
        assert_eq!(got, data[..got.len()]);
        let mut page = front.join(tail, &lane);
        page.restart(0);
        page.push(b"next").expect("next reply fits");
        let (front, _tail) = queue::Half::cut(page);
        let _ = front.submit(common::Setup::slots::<One>(ring), slot);
        let (_, count) = land(&lane, ring);
        assert_eq!(count, Ok(4));
        let mut bytes = [0; 4];
        client
            .read_exact(&mut bytes)
            .expect("read from reused slot");
        assert_eq!(&bytes, b"next");
    }
}

#[test]
fn reset() {
    for test in [Run::Reset, Run::Unix] {
        let plan = common::Setup::plan::<4, 8, 3>();
        let room = common::Setup::room::<2, 600_000>();
        let data = (0..600_000).map(|i| (i % 251) as u8).collect();
        let mut store = (room, data);
        queue::Ring::<native::Engine>::mount(&plan, &mut store, test).expect("mount native ring");
        queue::Ring::<sealed::Engine>::mount(&plan, &mut store, test).expect("interpreter");
        use native::{Look, Polled, Sleep};
        queue::Ring::<Polled<Look>>::mount(&plan, &mut store, test).expect("look");
        queue::Ring::<Polled<Sleep>>::mount(&plan, &mut store, test).expect("sleep");
    }
}
