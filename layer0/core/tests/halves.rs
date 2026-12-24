use dope::queue;
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::os::unix::net;

pub mod common;

const PLAN: ring::Plan = common::Setup::plan::<4, 8, 3>();

enum Run {
    Play(play::Net),
    Pair(net::UnixStream, net::UnixStream),
    Stuck(net::UnixStream, net::UnixStream, usize),
    Mixed,
}

impl Run {
    /// the played kernel carries what one file sent to the other
    fn carry(&self) {
        if let Self::Play(net) = self {
            let bytes = net.at(1).sent(usize::MAX);
            net.at(2).say(&bytes);
        }
    }
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = ();
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut queue::Room,
        (): &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use common::{End, NOW};
        use dope::{
            queue::{Half, One, Recv, Tag},
            timer::Due,
        };
        use std::os::fd::AsFd;

        let field = ring.lease::<Tag<1>>().expect("field");
        let (lane, mut rows) = room.lane(field);
        let mut page = rows.next().expect("page");
        page.owner = 7;
        page.push(b"out1").expect("front");
        let (front, mut tail) = Half::cut(page);
        assert_eq!((front.owner(), tail.owner()), (7, 7));
        let files = ring.files(2).expect("files");
        let (out, input) = (files.at(0), files.at(1));
        match &self {
            Self::Pair(a, b) | Self::Stuck(a, b, _) => {
                ring.install(out, a.as_fd()).expect("sender");
                ring.install(input, b.as_fd()).expect("peer");
            }
            Self::Mixed => {
                let (_, other) = Half::cut(rows.next().expect("another page"));
                front.join(other, &lane);
                return;
            }
            Self::Play(_) => {}
        }
        let _ = front.submit(common::Setup::slots::<One>(ring), out);
        ring.enter(NOW, Due::PAST);
        self.carry();
        if let Self::Stuck(_, mut peer, count) = self {
            use dope::queue::Zero;
            use std::io::Read;
            for turn in 0..1000 {
                tail.space().rest().fill(turn as u8);
            }
            assert!(ring.batch::<Zero>().front().is_none());
            peer.read_exact(&mut vec![0; count]).expect("drain");
            let (_, sent, _) = Half::land(
                &lane,
                End::land(End::wait(ring).once::<Tag<1>, queue::Send>()),
            );
            assert_eq!(sent, Ok(4));
            let mut bytes = [0; 4];
            peer.read_exact(&mut bytes).expect("front");
            assert_eq!(&bytes, b"out1");
            return;
        }
        tail.space().rest()[..2].copy_from_slice(b"++");
        tail.space().land(2);
        let (front, sent, _) = Half::land(
            &lane,
            End::land(End::wait(ring).once::<Tag<1>, queue::Send>()),
        );
        assert_eq!(sent, Ok(4));
        let mut page = front.join(tail, &lane);
        assert_eq!(page.as_ref(), b"++");

        page.restart(0);
        page.push(b"abcdefgh").expect("eight more");
        let (front, tail) = Half::cut(page);
        let _ = front.submit(common::Setup::slots::<One>(ring), out);
        ring.enter(NOW, Due::PAST);
        self.carry();
        let (front, sent, _) = Half::land(
            &lane,
            End::land(End::wait(ring).once::<Tag<1>, queue::Send>()),
        );
        assert_eq!(sent, Ok(8));
        let mut page = front.join(tail, &lane);
        page.mark(0..0);
        let (front, tail) = Half::cut(page);
        let _ = tail.submit(common::Setup::slots::<One>(ring), input);
        ring.enter(NOW, Due::PAST);
        assert!(front.get().is_empty());
        let (tail, read, _) = Half::land(&lane, End::land(End::wait(ring).once::<Tag<1>, Recv>()));
        assert_eq!(read, Ok(12));
        let mut page = front.join(tail, &lane);
        assert_eq!(page.rest(), b"out1abcdefgh");

        page.mark(0..2);
        let (front, tail) = Half::cut(page);
        let _ = tail.submit(common::Setup::slots::<One>(ring), input);
        ring.enter(NOW, Due::PAST);
        assert_eq!(front.get(), b"ou");
    }
}

#[test]
fn played() {
    let mut room = common::Setup::room::<2, 16>();
    let run = Run::Play(play::Net::new());
    queue::Ring::<play::Engine>::mount(&PLAN, &mut room, run).expect("mount played ring");
    let page = room.pages().next().expect("received page");
    assert_eq!(page.get().split_at(2), (&b"ou"[..], &[0xee; 14][..]));
}

#[test]
fn native() {
    let (a, b) = net::UnixStream::pair().expect("Unix stream pair");
    let mut room = common::Setup::room::<2, 16>();
    <queue::Ring>::mount(&PLAN, &mut room, Run::Pair(a, b)).expect("mount native ring");
    let page = room.pages().next().expect("received page");
    assert_eq!(page.get(), b"out1abcdefgh\0\0\0\0");
    use dope_test::Child;
    Child::new("mixed").dies("page join");
}

#[test]
#[ignore = "child"]
fn mixed() {
    let _net = play::Net::new();
    queue::Ring::<play::Engine>::mount(&PLAN, &mut common::Setup::room::<2, 16>(), Run::Mixed)
        .expect("mount played ring");
}

#[test]
fn stuck() {
    use std::io::Write;
    let (mut a, b) = net::UnixStream::pair().expect("pair");
    a.set_nonblocking(true).expect("nonblocking");
    let mut count = 0;
    loop {
        use std::io::ErrorKind;
        match a.write(&[0; 4096]) {
            Ok(n) => count += n,
            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
            other => panic!("{other:?}"),
        }
    }
    a.set_nonblocking(false).expect("blocking");
    let run = Run::Stuck(a, b, count);
    <queue::Ring>::mount(&PLAN, &mut common::Setup::room::<2, 16>(), run).expect("mount");
}
