use dope::timer;
use dope_manifold::worker::{self, tcp};
use std::{
    io::{Read as _, Write as _},
    net, num,
    sync::mpsc,
    thread, time,
};

fn client(addr: net::SocketAddr) -> net::TcpStream {
    let limit = time::Duration::from_secs(3);
    let start = time::Instant::now();
    loop {
        match net::TcpStream::connect(addr) {
            Err(e)
                if e.kind() == std::io::ErrorKind::ConnectionRefused && start.elapsed() < limit =>
            {
                thread::sleep(time::Duration::from_millis(1));
            }
            result => {
                let stream = result.expect("connect");
                stream.set_read_timeout(Some(limit)).expect("timeout");
                return stream;
            }
        }
    }
}

struct Echo;

impl worker::Host for Echo {
    type Log = ();
}

impl dope::Service for Echo {
    type Io = tcp::Listener;

    fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
        reply.send(bytes)
    }
}

#[test]
fn echo() {
    let [addr] = dope_test::Server::free().expect("port");
    thread::spawn(move || tcp::Listener::bind(addr).run(Echo).expect("echo"));
    let mut peers: Vec<_> = (0..20).map(|_| client(addr)).collect();
    for (i, peer) in peers.iter_mut().enumerate() {
        for size in [1, 127, 65536, 100_000] {
            let bytes: Vec<_> = (i..i + size).map(|n| n as u8).collect();
            peer.write_all(&bytes).expect("write");
            let mut got = vec![0; size];
            peer.read_exact(&mut got).expect("read");
            assert_eq!(got, bytes);
        }
        peer.shutdown(net::Shutdown::Write).expect("finish");
        assert_eq!(peer.read(&mut [0]).expect("end"), 0);
    }
}

/// says each line back without its end, and reports it
struct Lines(mpsc::Sender<usize>);

impl worker::Host for Lines {
    type Log = ();
}

impl dope::Service for Lines {
    type Io = tcp::Listener;

    fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
        let Some(end) = bytes.iter().position(|&b| b == b'\n') else {
            return reply.wait();
        };
        self.0.send(end).expect("test");
        let count = num::NonZeroUsize::MIN.saturating_add(end);
        reply.prefix(count, &bytes[..end])
    }
}

#[test]
fn prefix() {
    let [addr] = dope_test::Server::free().expect("port");
    let (lines, asked) = {
        use std::sync::mpsc::channel;
        channel()
    };
    thread::spawn(move || {
        tcp::Listener::bind(addr)
            .peers(1)
            .run(Lines(lines))
            .expect("lines")
    });
    let mut peer = client(addr);
    peer.set_nodelay(true).expect("no delay");
    peer.write_all(b"a\nbc\nd").expect("lines");
    let mut got = [0; 6];
    peer.read_exact(&mut got[..3]).expect("answers");
    peer.write_all(b"ef\n").expect("rest");
    peer.read_exact(&mut got[3..]).expect("answer");
    assert_eq!(&got, b"abcdef");
    // a peer that reads late: every line is asked for once
    asked.try_iter().for_each(drop);
    let line = [&[b'x'; 5_000][..], b"\n"].concat();
    let mut sends = peer.try_clone().expect("clone");
    let count = 4_000;
    let bytes = line.repeat(count);
    let sender = thread::spawn(move || sends.write_all(&bytes).expect("lines"));
    thread::sleep(time::Duration::from_millis(300));
    let mut got = vec![0; 5_000];
    for _ in 0..count {
        peer.read_exact(&mut got).expect("late");
        assert_eq!(got, line[..5_000]);
    }
    sender.join().expect("sent");
    assert_eq!(asked.try_iter().count(), count);
    // the peer closes behind half a line
    peer.write_all(b"half").expect("half");
    peer.shutdown(net::Shutdown::Write).expect("finish");
    assert_eq!(peer.read(&mut [0]).expect("end"), 0);
    // a line that never ends
    let mut peer = client(addr);
    let long = peer
        .write_all(&[b'x'; 200_000])
        .and_then(|()| peer.read_exact(&mut [0]));
    assert!(long.is_err());
}

struct Large;

impl worker::Host for Large {
    type Log = ();
}

impl dope::Service for Large {
    type Io = tcp::Listener;

    fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
        use dope_manifold::worker::tcp::Capacity;
        use o3::proof::outcome::Dearth;
        let (result, cause) = match bytes[0] {
            0 => (
                reply.send(&[0; 65537]),
                Capacity::Output(Dearth {
                    need: 65537,
                    spare: 65536,
                }),
            ),
            1 => return reply.prefix(num::NonZeroUsize::MIN, &[1; 40000]),
            2 => return reply.send(&[2; 40000]),
            _ => (
                reply.prefix(num::NonZeroUsize::MAX, b"bad"),
                Capacity::Input,
            ),
        };
        assert_eq!(result.as_ref().err(), Some(&cause));
        result
    }
}

#[test]
fn full() {
    let [addr] = dope_test::Server::free().expect("port");
    thread::spawn(move || {
        tcp::Listener::bind(addr)
            .peers(3)
            .run(Large)
            .expect("large")
    });
    for byte in [0, 3] {
        let mut peer = client(addr);
        peer.write_all(&[byte]).expect("write");
        let cut = peer.read(&mut [0]).map_err(|error| error.kind());
        assert_eq!(cut, Err(std::io::ErrorKind::ConnectionReset));
    }
    let mut peer = client(addr);
    peer.write_all(&[1, 2]).expect("pair");
    let mut got = [0; 40000];
    for byte in [1, 2] {
        peer.read_exact(&mut got).expect("large");
        assert!(got.iter().all(|&b| b == byte));
    }
}

struct Alarm<'a>(&'a mut Option<time::Instant>);

impl dope::Service for Alarm<'_> {
    type Io = worker::alarm::Once;

    fn serve(&mut self, _: timer::Tick) {
        assert!(self.0.replace(time::Instant::now()).is_none());
    }
}

#[test]
fn alarm() {
    let mut called = None;
    let start = time::Instant::now();
    worker::alarm::Once::after(timer::Span::ms(50))
        .run(Alarm(&mut called))
        .expect("alarm");
    let elapsed = called.expect("called").duration_since(start);
    assert!((50..5000).contains(&elapsed.as_millis()), "{elapsed:?}");
}

#[test]
fn taken() {
    use dope::socket::install;
    use dope_sys::socket::addr::Bind;
    use std::net::TcpListener;
    let socket = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = socket.local_addr().expect("address");
    let start = time::Instant::now();
    let result = tcp::Listener::bind(addr).run(Echo);
    assert!(matches!(
        result,
        Err(tcp::Error::Socket(install::Error::Bind(Bind::Taken)))
    ));
    // binding is retried for a while: a killed server holds its port that long
    assert!(start.elapsed() < time::Duration::from_secs(10));
}

enum Quick {}

impl dope_manifold::io::Pace for Quick {
    const PEERS: u32 = 2;
    const READ: timer::Span = timer::Span::ms(100);
    const SEND: timer::Span = timer::Span::ms(300);
}

struct Fill;

impl worker::Host for Fill {
    type Log = ();
}

impl dope::Service for Fill {
    type Io = tcp::Listener<Quick>;

    fn serve<'a>(&'a mut self, (_, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
        reply.send(&[7; 60_000])
    }
}

#[test]
fn silent() {
    let [addr] = dope_test::Server::free().expect("port");
    thread::spawn(move || tcp::Listener::bind(addr).run(Fill).expect("fill"));
    let mut quiet = [client(addr), client(addr)];
    thread::sleep(time::Duration::from_millis(20));
    let mut third = client(addr);
    third.write_all(b"x").expect("write");
    let mut got = vec![0; 60_000];
    third.read_exact(&mut got).expect("served");
    assert_eq!(quiet[0].read(&mut [0]).expect("ended"), 0);
    let mut stuck = client(addr);
    let start = time::Instant::now();
    stuck.set_nonblocking(true).expect("flood");
    while start.elapsed() < time::Duration::from_secs(2) {
        if stuck
            .write(&[1; 4096])
            .is_err_and(|e| e.kind() != std::io::ErrorKind::WouldBlock)
        {
            return;
        }
        thread::sleep(time::Duration::from_millis(5));
    }
    panic!("a peer that takes nothing stays");
}

/// a question; the first byte says whether its answer is long
const ASK: usize = 97;
const LONG: usize = 60_000;

struct Asks;

impl worker::Host for Asks {
    type Log = ();
}

impl dope::Service for Asks {
    type Io = tcp::Listener;

    fn serve<'a>(&'a mut self, (bytes, reply): (&'a [u8], tcp::Reply<'a>)) -> tcp::Result<'a> {
        let size = num::NonZeroUsize::new(ASK).filter(|size| size.get() <= bytes.len());
        let Some(size) = size else {
            return reply.wait();
        };
        let answer = if bytes[0] == 1 { LONG } else { 1 };
        reply.prefix(size, &[7; LONG][..answer])
    }
}

/// each asks on in small pieces while its first answers wait; a kernel that is full of them must still hear its peer
#[test]
fn deaf() {
    const LONGS: usize = 5;
    const ALL: usize = 2500;
    let [addr] = dope_test::Server::free().expect("port");
    thread::spawn(move || tcp::Listener::bind(addr).run(Asks).expect("asks"));
    let mut asks = vec![0; ALL * ASK];
    for at in 0..LONGS {
        asks[at * ASK] = 1;
    }
    let want = LONGS * LONG + ALL - LONGS;
    // pieces of many sizes, for how they lie in the kernel is what matters
    let mut peers: Vec<_> = (0..48)
        .map(|at| {
            let peer = client(addr);
            peer.set_nodelay(true).expect("small segments");
            peer.set_nonblocking(true).expect("many at once");
            (peer, 40 + 7 * at, 0, 0)
        })
        .collect();
    use std::io;
    let count = |result: io::Result<usize>| match result {
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => 0,
        result => result.expect("an open connection"),
    };
    let mut room = [0; 16384];
    let mut last = time::Instant::now();
    while peers.iter().any(|&(.., got)| got < want) {
        let mut moved = 0;
        for (peer, size, sent, got) in &mut peers {
            if *sent < asks.len() {
                let end = asks.len().min(*sent + *size);
                let more = count(peer.write(&asks[*sent..end]));
                *sent += more;
                moved += more;
            }
            // as slow as it asks, so that an answer waits
            let most = if *sent < asks.len() {
                *size
            } else {
                room.len()
            };
            if *got < want {
                let more = count(peer.read(&mut room[..most]));
                *got += more;
                moved += more;
            }
        }
        if moved != 0 {
            last = time::Instant::now();
        }
        let deaf = peers.iter().filter(|&&(.., got)| got < want).count();
        assert!(last.elapsed().as_secs() < 5, "{deaf} wait for ever");
    }
}
