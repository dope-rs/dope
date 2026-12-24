use dope::queue;
use dope_sys::ring;
use dope_test::play;
use o3::proof::region;
use std::{mem, os::unix, rc};

pub mod common;
pub mod sealed;

enum Run {
    Haul,
    Panic,
    Play(play::Net),
}

/// who receives what is sent
enum Peer {
    Real(unix::net::UnixStream),
    Play(play::Net),
}

struct Bad;

impl AsRef<[u8]> for Bad {
    fn as_ref(&self) -> &[u8] {
        panic!("body")
    }
}

impl<K: ring::raw::Kernel> queue::Start<K> for Run {
    type Store = queue::Room;
    type Bed<'d> = (
        [mem::MaybeUninit<queue::Cargo<'d, queue::Tag<0>, Bad>>; 1],
        [mem::MaybeUninit<queue::Cargo<'d, queue::Tag<0>, rc::Rc<[u8]>>>; 1],
    );
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        room: &'d mut queue::Room,
        (bad, good): &'d mut Self::Bed<'d>,
    ) where
        Self: 'd,
    {
        use dope::queue::{Half, Haul, One};
        use std::io::Read;

        let slot = ring.files(1).expect("file").at(0);
        let mut peer = match &self {
            Self::Play(net) => Peer::Play(net.clone()),
            _ => {
                use dope_sys::socket::option::Kind;
                use libc::{SO_SNDBUF, SOL_SOCKET};
                use std::os::fd::AsFd;
                let (send, peer) = unix::net::UnixStream::pair().expect("pair");
                Kind::set(send.as_fd(), SOL_SOCKET, SO_SNDBUF, &[16 * 1024]).expect("buffer");
                ring.install(slot, send.as_fd()).expect("install");
                Peer::Real(peer)
            }
        };
        let field = ring.lease::<queue::Tag<0>>().expect("pages");
        let (pool, mut loans) = room.lane(field);
        if let Self::Panic = self {
            use dope::queue::Two;
            use std::panic::{AssertUnwindSafe, catch_unwind};
            let field = ring.lease::<queue::Tag<1>>().expect("bad");
            let (_, mut rows) = field.lane(bad, [queue::Cargo::BLANK].into_iter());
            let mut row = rows.next().expect("bad");
            row.put(Some(Half::cut(loans.next().expect("page")).0), Bad);
            let slots = common::Setup::slots::<One>(ring);
            assert!(catch_unwind(AssertUnwindSafe(|| row.submit::<Haul, _>(slots, slot))).is_err());
            assert!(!ring.is_full::<Two>());
        }
        let field = ring.lease::<queue::Tag<2>>().expect("good");
        let (lane, mut rows) = field.lane(good, [queue::Cargo::BLANK].into_iter());
        let mut row = rows.next().expect("row");
        let mut page = loans.next().expect("page");
        let size = match self {
            Self::Haul => 600_000,
            _ => 3,
        };
        let mut body: rc::Rc<[u8]> = (0..size).map(|n| (n % 251) as u8).collect();
        let addr = rc::Rc::as_ptr(&body);
        let mut bytes = vec![0; 4 + size];
        for head in [b"one!", b"two!"] {
            use std::ptr::eq;
            page.restart(0);
            page.push(head).expect("head");
            let (front, tail) = Half::cut(page);
            row.put(Some(front), body);
            if head == b"two!" {
                // the second one goes in pieces
                row.most = 90_000;
            }
            let (mut tail, mut free) = (Some(tail), None);
            let (mut sent, mut turns) = (0, 0);
            let back = loop {
                use crate::common::{End, NOW};
                use dope::timer::Due;
                let (flight, _) = row.submit::<Haul, _>(common::Setup::slots::<One>(ring), slot);
                ring.enter(NOW, Due::PAST);
                if let Peer::Play(net) = &peer {
                    let part = net.at(1).sent(5);
                    bytes[sent..][..part.len()].copy_from_slice(&part);
                }
                let count;
                (row, count, _) = lane.settle(End::done(flight, End::wait(ring).once()));
                let count = count.expect("sent");
                assert!(count as usize <= row.most);
                turns += 1;
                let end = sent + count as usize;
                assert!(sent < end && end <= bytes.len());
                if let Peer::Real(peer) = &mut peer {
                    if turns == 1 && matches!(self, Self::Haul) {
                        use std::{thread::sleep, time::Duration};
                        sleep(Duration::from_millis(20));
                    }
                    peer.read_exact(&mut bytes[sent..end]).expect("receive");
                }
                sent = end;
                let (front, back) = row.land(count);
                if let Some(front) = front {
                    let mut page = front.join(tail.take().expect("once"), &pool);
                    assert!(page.rest().is_empty());
                    page.get_mut().fill(9);
                    free = Some(page);
                }
                assert!(free.is_some() && row.is_blank() == back.is_some());
                if let Some(back) = back {
                    break back;
                }
            };
            assert_eq!(sent, bytes.len());
            assert!(eq(addr, rc::Rc::as_ptr(&back)));
            assert_eq!(&bytes[..4], head);
            assert!(&bytes[4..] == back.as_ref());
            match self {
                Self::Haul => assert!(turns > 2),
                Self::Play(_) => assert_eq!(turns, 2),
                Self::Panic => {}
            }
            page = free.expect("window");
            body = back;
        }
    }
}

fn run<K: ring::raw::Kernel>(test: Run) {
    let plan = common::Setup::plan::<2, 4, 2>();
    let mut room = common::Setup::room::<2, 4>();
    queue::Ring::<K>::mount(&plan, &mut room, test).expect("mount");
}

#[test]
fn haul() {
    run::<native::Engine>(Run::Haul);
    run::<sealed::Engine>(Run::Haul);
    run::<native::Polled<native::Look>>(Run::Haul);
    run::<native::Polled<native::Sleep>>(Run::Haul);
}

#[test]
fn panic() {
    run::<native::Engine>(Run::Panic);
    run::<sealed::Engine>(Run::Panic);
    run::<native::Polled<native::Look>>(Run::Panic);
    run::<native::Polled<native::Sleep>>(Run::Panic);
}

#[test]
fn played() {
    use dope_test::play::Engine;
    run::<Engine>(Run::Play(play::Net::new()));
}
