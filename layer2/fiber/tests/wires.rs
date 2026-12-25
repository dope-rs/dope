//! what waits for others: a line, another program, packets

use dope::native;
use dope_fiber::{Service as _, file::wires, several};
use std::{os::unix, thread};

const SHORT: std::time::Duration = std::time::Duration::from_millis(5);

/// a door whose line is full
struct Full {
    door: std::net::TcpListener,
    at: std::net::SocketAddr,
    /// whether guests wait before it; some kernels let them in or send them away
    waits: bool,
    _line: Vec<std::net::TcpStream>,
}

impl Full {
    fn new() -> Self {
        use dope_sys::socket::{Domain, Prepare as _, addr::Internet};
        use std::{io::ErrorKind, os::fd::AsFd as _};
        let own = native::Host::dial(Domain::Inet4).expect("a socket");
        let any = (&std::net::SocketAddr::from(([127, 0, 0, 1], 0))).into();
        let any: Internet = any;
        assert!(any.as_addr().bind(own.as_fd()).is_ok(), "bound");
        native::Host::listen(own.as_fd(), 1).expect("a short line");
        let door = std::net::TcpListener::from(own);
        let at = door.local_addr().expect("an address");
        let mut line = Vec::new();
        let cause = loop {
            match std::net::TcpStream::connect_timeout(&at, 40 * SHORT) {
                Ok(peer) => line.push(peer),
                Err(cause) => break cause,
            }
        };
        Self {
            door,
            at,
            waits: cause.kind() == ErrorKind::TimedOut,
            _line: line,
        }
    }
}

struct Leaves(Full);

#[dope_fiber::service]
impl Leaves {
    async fn serve(&mut self, wires: wires::Wires<1>) {
        use std::net::Ipv4Addr;
        // more than there are jobs: whoever gives up takes the wait of the kernel with him
        for at in 0..40 {
            use dope_fiber::file;
            if !self.0.waits {
                let end = wires.dial(self.0.at).await.err();
                let is_away = matches!(end, None | Some(file::wires::Fault::Dial(_)));
                assert!(is_away, "{end:?}");
                continue;
            }
            let end = if at % 2 == 0 {
                wires.dial(self.0.at).timeout(SHORT).await.err()
            } else {
                let lost = wires
                    .dial(self.0.at)
                    .select(dope_fiber::time::sleep(SHORT))
                    .await;
                assert!(matches!(lost, several::Either::Right(())), "{at}");
                None
            };
            let is_late = matches!(end, Some(file::wires::Fault::File(file::Fault::Late(_))));
            assert_eq!(is_late, at % 2 == 0, "{at}: {end:?}");
        }
        let door = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        let at = door.local_addr().expect("an address");
        let good = wires.dial(at).timeout(100 * SHORT).await;
        assert!(good.is_ok(), "{:?}", good.err());
        drop(good);
        if !self.0.waits {
            return;
        }
        // and those that wait there now are let in, one behind the other
        let door = self.0.door.try_clone().expect("the same door");
        thread::spawn(move || {
            use std::thread::sleep;
            sleep(10 * SHORT);
            while let Ok((peer, _)) = door.accept() {
                drop(peer);
            }
        });
        let waited = wires.dial(self.0.at).timeout(1000 * SHORT).await;
        assert!(waited.is_ok(), "{:?}", waited.err());
    }
}

#[test]
fn leaves() {
    let end = Leaves(Full::new()).run::<native::Engine, (), 1>(());
    end.expect("a service");
}

struct Child;

#[dope_fiber::service]
impl Child {
    async fn serve(&mut self, wires: wires::Wires<1>) {
        for _ in 0..40 {
            use std::process::{Command, Stdio};
            let mut child = Command::new("sh")
                .args(["-c", "echo one; read next; echo two"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .expect("a child");
            let mut come = wires.come(child.stdout.take().expect("its output")).await;
            let heard = come.read().into_owned().await;
            assert_eq!(heard, Ok(Some(b"one\n".to_vec())));
            let none = come.read().select(dope_fiber::time::sleep(SHORT / 5)).await;
            assert!(matches!(none, several::Either::Right(())));
            // it goes on once we have nothing more to say
            drop(child.stdin.take());
            let heard = come.read().into_owned().await;
            assert_eq!(heard, Ok(Some(b"two\n".to_vec())));
            assert_eq!(come.read().into_owned().await, Ok(None));
            assert!(child.wait().expect("its end").success());
        }
    }
}

#[test]
fn child() {
    Child.run::<native::Engine, (), 1>(()).expect("a service");
}

/// whoever pings is answered
#[dope_fiber::fiber]
async fn echo(tun: &wires::Packets) -> usize {
    let mut count = 0;
    loop {
        let packet = tun.recv().await.expect("a packet");
        if packet == b"end" {
            return count;
        }
        count += 1;
        tun.send(packet).await.expect("room");
    }
}

struct Tun(unix::net::UnixDatagram);

#[dope_fiber::service]
impl Tun {
    async fn serve(&mut self, wires: wires::Wires<2>) {
        let near = |size: usize| vec![size as u8; size];
        let (ours, peer) = unix::net::UnixDatagram::pair().expect("two ends");
        let tun = wires.tun(ours).await;
        // one that is given up takes no packet with it
        for size in [1, 1400, 9000, 40_000] {
            let none = tun.recv().select(dope_fiber::time::sleep(SHORT)).await;
            assert!(matches!(none, several::Either::Right(())));
            if size > 2048 && peer.send(&near(size)).is_err() {
                // macOS has no longer ones between local sockets
                break;
            } else if size <= 2048 {
                peer.send(&near(size)).expect("sent");
            }
            assert!(tun.recv().await == Ok(&near(size)[..]), "{size}");
            tun.send(near(size)).await.expect("room");
            let mut room = [0; 1 << 16];
            let count = peer.recv(&mut room).expect("a packet");
            assert!(room[..count] == near(size), "{size}: {count}");
        }
        // two who hear at once get one each
        let both = (tun.recv(), tun.recv());
        for word in [b"one", b"two"] {
            peer.send(word).expect("sent");
        }
        let (one, two) = both.try_join().await.expect("two packets");
        assert!([[one, two], [two, one]].contains(&[b"one", b"two"]));
        // many times, and dropped with a read that waits: no job is left behind
        for _ in 0..40 {
            let (ours, _peer) = unix::net::UnixDatagram::pair().expect("two ends");
            let gone = wires.tun(ours).await;
            let none = gone.recv().select(dope_fiber::time::sleep(SHORT / 5)).await;
            assert!(matches!(none, several::Either::Right(())));
        }
        let ours = self.0.try_clone().expect("the same end");
        assert_eq!(echo(&wires.tun(ours).await).await, 100);
    }
}

#[test]
fn tun() {
    let (ours, peer) = unix::net::UnixDatagram::pair().expect("two ends");
    let pings = thread::spawn(move || {
        let mut room = [0; 100];
        for at in 0..100u8 {
            peer.send(&[at; 60]).expect("sent");
            assert_eq!(peer.recv(&mut room).expect("a packet"), 60);
            assert_eq!(room[..60], [at; 60]);
        }
        peer.send(b"end").expect("sent");
        peer
    });
    Tun(ours)
        .run::<native::Engine, (), 1>(())
        .expect("a service");
    drop(pings.join().expect("all pings"));
}
