//! what the kernel holds of a connection whose two sides send and do not read, against its place in `limit::House`
use dope::{limit, queue};
use dope_sys::ring;
use o3::proof::region;
use sealed::tcp;
use std::{env::consts, io, net, os::fd::AsFd as _};

pub mod common;
pub mod sealed;

/// the first window, and the largest send without a loan
const WINDOW: u32 = 8 << 10;
const SEND: usize = 16 << 10;

/// asks for what a worker asks for behind an accept
struct Seat<'a>(&'a net::TcpStream);

impl<K: ring::raw::Kernel> queue::Start<K> for Seat<'_> {
    type Store = ();
    type Bed<'d>
        = ()
    where
        Self: 'd;
    type Out = ();

    fn start<'d>(
        self,
        ring: &mut queue::Ring<'d, K>,
        _: region::Sprout<'d, ()>,
        (): &'d mut (),
        (): &'d mut (),
    ) where
        Self: 'd,
    {
        use common::NOW;
        use dope::{
            queue::{Bound, Set},
            timer::Due,
        };
        let slot = ring.files(1).expect("file").at(0);
        ring.install(slot, self.0.as_fd()).expect("install");
        let size = Bound::of(WINDOW);
        for set in [Set::Come(size), Set::Open(size)] {
            use dope::queue::One;
            let _ = common::Setup::slots::<One>(ring).set(slot, set);
        }
        ring.enter(NOW, Due::PAST);
    }
}

/// sends until the kernel has taken nothing for a while; returns how much it took
fn fill(piece: &[u8], send: impl Fn(&[u8]) -> io::Result<usize>) -> usize {
    let mut all = 0;
    let mut still = 0..5;
    while still.next().is_some() {
        while let Ok(count) = send(piece) {
            all += count;
            still = 0..5;
        }
        use std::{thread::sleep, time::Duration};
        sleep(Duration::from_millis(5));
    }
    all
}

/// a stream as the door gives it, and its peer; neither waits
fn pair() -> (net::TcpStream, net::TcpStream) {
    use dope::{
        native::Engine,
        socket::{Backlog, Door, option::Set},
    };
    let door = Door {
        depth: Backlog::fixed::<8>(),
        options: &Set::serve(None),
    };
    let (port, at) = door.open(([127, 0, 0, 1], 0).into()).expect("listen");
    let peer = net::TcpStream::connect(at).expect("connect");
    use std::net::TcpListener;
    let (stream, _) = TcpListener::from(port).accept().expect("accept");
    let plan = common::Setup::plan::<8, 16, 2>();
    queue::Ring::<Engine>::mount(&plan, &mut (), Seat(&stream)).expect("mount");
    for side in [&stream, &peer] {
        side.set_nonblocking(true).expect("nonblocking");
        side.set_nodelay(true).expect("no delay");
    }
    (stream, peer)
}

/// its sizes hang on the width of the network: it has to be run over 1,500, 9,001 and 65,536 bytes
#[test]
fn full() {
    use std::io::{Read as _, Write as _};
    if consts::OS != "linux" {
        return;
    }
    let bytes = vec![b'x'; 64 << 10];
    let mut most = [0; 2];
    for size in [1, 1_000, bytes.len()] {
        let (mut stream, mut peer) = pair();
        // whoever has read much may be sent as little as before
        let mut read = vec![0; bytes.len()];
        for _ in 0..200 {
            let _ = peer.write(&bytes);
            let _ = stream.read(&mut read);
        }
        for _ in 0..30 {
            fill(&bytes[..size], |piece| (&peer).write(piece));
            fill(&bytes[..SEND], |piece| tcp::send(&stream, piece));
            let held = tcp::held(&stream);
            most = [0, 1].map(|at| most[at].max(held[at]));
            // the peer takes a little now and then
            let _ = peer.read(&mut read[..3_000]);
        }
    }
    eprintln!("came {}, to go {}", most[0], most[1]);
    let [come, gone] = most.map(u64::from);
    assert!(come <= limit::House::COME, "{come} bytes came");
    assert!(gone <= limit::House::GONE, "{gone} bytes to go");
}

/// one whole send above the smallest buffer: its bytes, and two pages
#[test]
fn long() {
    use std::io::Read as _;
    if consts::OS != "linux" {
        return;
    }
    let bytes = vec![b'x'; 64 << 10];
    for size in [16, 24, 32, 48, 64].map(|size| size << 10) {
        let (stream, mut peer) = pair();
        let mut most = 0;
        for _ in 0..30 {
            fill(&bytes[..size], |piece| tcp::send(&stream, piece));
            let [_, gone] = tcp::held(&stream);
            most = most.max(gone as usize);
            let _ = peer.read(&mut [0; 3_000]);
        }
        assert!(most <= size + 8_192, "{size}: {most}");
    }
}

/// what lands of a peer that breaks its window: one piece more, into a queue that is empty
#[test]
#[ignore = "a child"]
fn breaks() {
    let bytes = vec![b'x'; 64 << 10];
    let mut most = 0;
    for wide in [1_500, 9_001, 65_536] {
        use sealed::tcp::up;
        up(wide);
        for size in [1, 1_000, 8_192, bytes.len()] {
            use sealed::tcp::burst;
            use std::io::Write as _;
            let (stream, peer) = pair();
            burst(&peer);
            fill(&bytes[..size], |piece| (&peer).write(piece));
            let [come, _] = tcp::held(&stream);
            most = most.max(come);
        }
    }
    assert!(u64::from(most) <= limit::House::COME, "{most} bytes came");
}

#[test]
fn broken() {
    use dope_test::Child;
    use std::env::current_exe;
    let own = || {
        use std::process::Command;
        let mut own = Command::new("unshare");
        own.args(["--map-root-user", "--net"]);
        own
    };
    if !own().arg("true").status().is_ok_and(|end| end.success()) {
        eprintln!("not asked: no network of our own here");
        return;
    }
    let mut test = own();
    test.arg(current_exe().expect("this test"));
    test.args(["--exact", "breaks", "--ignored"]);
    Child::from(test).lives();
}
