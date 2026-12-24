//! what the kernel holds of a connection whose two sides send and do not read, against its place in `limit::Purse`
use dope::queue;
use dope_sys::ring;
use o3::proof::region;
use std::{io, net, os::fd::AsFd as _};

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
    use dope::limit::Purse;
    use std::{
        env::consts::OS,
        io::{Read as _, Write as _},
    };
    if OS != "linux" {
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
            use sealed::tcp::{held, send};
            fill(&bytes[..SEND], |piece| send(&stream, piece));
            let held = held(&stream);
            most = [0, 1].map(|at| most[at].max(held[at]));
            // the peer takes a little now and then
            let _ = peer.read(&mut read[..3_000]);
        }
    }
    eprintln!("came {}, to go {}", most[0], most[1]);
    let [come, gone] = most.map(u64::from);
    assert!(come <= Purse::COME, "{come} bytes came");
    assert!(gone <= Purse::GONE, "{gone} bytes to go");
}
