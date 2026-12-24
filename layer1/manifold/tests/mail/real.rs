use crate::{common, turn};
use dope::{queue, timer, wake};
use dope_manifold::{chore, post, worker};
use dope_sys::socket::addr;
use dope_test::play;
use std::{net, ops, time};

fn live<T: turn::Mail>(
    body: T,
    test: impl for<'r, 'd> FnOnce(
        &mut worker::Worker<'r, 'd, common::Kinds<'d, common::Common<T>, 64, 2>>,
        net::SocketAddr,
    ),
) {
    use crate::common::Rooms;
    use dope::{datagram::Quic, native::Engine};
    use std::{num::NonZeroU16, os::fd::AsFd};
    let own = Quic {
        count: NonZeroU16::MIN,
        ahead: 0,
    };
    let (sockets, target) = own.bind(common::peer(0).into_std()).expect("bind");
    Rooms::<common::Common<T>, 64, 2>::open::<Engine, _>(T::BLANKS, 16, |site| {
        use crate::common::agent;
        let mut work = Rooms::mount(site, agent(body), Some(sockets[0].as_fd()));
        test(&mut work, target);
    });
}

struct Read<'a> {
    peers: &'a [net::UdpSocket; 4],
    begin: time::Instant,
    size: usize,
    seen: [[bool; 10]; 4],
    left: usize,
}

impl<'d> chore::Chore<'d> for Read<'_> {
    type Host = common::Host<'d, 2>;
    type Work = ();
    type Out = ();

    fn turn(
        &mut self,
        _: &mut (),
        _: &mut Self::Host,
        _: timer::Tick,
        wake: wake::Wake<'d>,
    ) -> ops::ControlFlow<(), timer::Due> {
        assert!(
            self.begin.elapsed() < time::Duration::from_secs(5),
            "{} unanswered",
            self.left
        );
        for (i, socket) in self.peers.iter().enumerate() {
            let mut bytes = [0; 1400];
            loop {
                use std::io::ErrorKind;
                match socket.recv(&mut bytes) {
                    Ok(n) => {
                        use std::mem::replace;
                        assert_eq!(n, self.size);
                        let j = bytes[0] as usize - 10 * i;
                        assert!(!replace(&mut self.seen[i][j], true));
                        assert!(bytes[..n].iter().all(|&b| b == bytes[0]));
                        self.left -= 1;
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(e) => panic!("{e}"),
                }
            }
        }
        if self.left == 0 {
            return ops::ControlFlow::Break(());
        }
        wake.wake();
        ops::ControlFlow::Continue(timer::Due::NONE)
    }
}

fn pass<'d, C: post::Courier<'d, Host = common::Host<'d, 2>>>(
    work: &mut worker::Worker<'_, 'd, common::Kinds<'d, C, 64, 2>>,
) {
    use dope_manifold::chore::Idle;
    let now = work.ring.now();
    let mut idle = Idle::NEW;
    let _ = work.step(now, &mut idle).expect("worker");
    work.ring.enter(now, timer::Due::PAST);
}

#[test]
fn real() {
    use crate::come::Echo;
    live(Echo::<1400>, |work, target| {
        use std::array::from_fn;
        let peers = from_fn(|_| {
            let socket = net::UdpSocket::bind(common::peer(0).into_std()).expect("bind");
            socket.connect(target).expect("connect");
            socket.set_nonblocking(true).expect("mode");
            socket
        });
        let begin = time::Instant::now();
        pass(work);
        peers[0].send(&[0; 1401]).expect("long");
        for round in 0..10 {
            let size = 1 + round * 1399 / 9;
            for (i, socket) in peers.iter().enumerate() {
                for j in 0..10 {
                    socket
                        .send(&[(10 * i + j) as u8; 1400][..size])
                        .expect("send");
                }
            }
            let read = Read {
                peers: &peers,
                begin,
                size,
                seen: [[false; 10]; 4],
                left: 40,
            };
            use dope_manifold::chore::Chores;
            let mut front = Chores::new(read, &mut work.host);
            work.drive(&mut front).expect("replies");
        }
        assert_eq!(work.host.seen.len(), 400);
    });
}

struct Flow;
struct Flows(addr::Internet);

impl turn::Mail for Flow {
    fn read<'d>(
        &self,
        _: &mut Vec<usize>,
        packet: &mut post::Packet<'_, 'd>,
        _: &mut impl post::Post<'d>,
    ) -> Option<u32> {
        Some(packet.bytes()[0].into())
    }
}

impl turn::Mail for Flows {
    fn write<'d, M: post::Post<'d>>(
        &self,
        _: &mut common::Log,
        mail: &mut M,
    ) -> Result<(), queue::Full> {
        let to = self.0;
        for flow in [1, 2, 1, 2, 1] {
            let mut page = mail.blank()?;
            page.push(&[flow as u8]).expect("page");
            let right = mail.right()?;
            use dope_manifold::post::Way;
            let held = mail.send(right, page, Way { to, flow });
            mail.drop(held);
        }
        Ok(())
    }
}

fn groups(net: &play::Net, groups: [&[u8]; 2]) {
    for group in groups {
        let sent = net.mail(1).batch(0, None);
        assert_eq!(sent.to, common::peer(1));
        let bytes: Vec<_> = sent.packets.iter().map(|(_, b)| b[0]).collect();
        assert_eq!(bytes, group);
    }
}

#[test]
fn flow() {
    common::mail(Flow, 16, |t| {
        for (flows, order) in [
            (&[1, 2, 1, 2, 1, 1][..], [&[1; 4][..], &[2; 2]]),
            (&[2, 1, 2], [&[2; 2], &[1]]),
        ] {
            for &flow in flows {
                t.net.mail(1).packet(Some(common::peer(1)), &[flow]);
            }
            t.pass();
            groups(&t.net, order);
            t.pass();
        }
    });
}

#[test]
fn flows() {
    common::mail(Flows(common::peer(1)), 16, |t| {
        t.work.bell.wake(0).wake();
        t.pass();
        groups(&t.net, [&[1; 3], &[2; 2]]);
    });
    let socket = net::UdpSocket::bind(common::peer(0).into_std()).expect("bind");
    let to = addr::Internet::from(&socket.local_addr().expect("receiver"));
    live(Flows(to), |work, target| {
        socket.connect(target).expect("connect");
        socket
            .set_read_timeout(Some(time::Duration::from_secs(5)))
            .expect("timeout");
        work.bell.wake(0).wake();
        pass(work);
        let mut got = [0; 5];
        for byte in &mut got {
            let mut buf = [0; 2];
            assert_eq!(socket.recv(&mut buf).expect("packet"), 1);
            *byte = buf[0];
        }
        got.sort_unstable();
        assert_eq!(got, [1, 1, 1, 2, 2]);
    });
}
