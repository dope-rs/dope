use std::{
    io, net,
    sync::{self, atomic},
};

pub(crate) mod cut;

struct Way {
    left: atomic::AtomicUsize,
    came: atomic::AtomicUsize,
    count: atomic::AtomicUsize,
}

impl Way {
    const OPEN: usize = usize::MAX;

    fn new() -> Self {
        Self {
            left: atomic::AtomicUsize::new(Self::OPEN),
            came: atomic::AtomicUsize::new(0),
            count: atomic::AtomicUsize::new(0),
        }
    }

    fn take(&self, count: usize) -> usize {
        let left = self.left.load(atomic::Ordering::SeqCst);
        if left == Self::OPEN {
            return count;
        }
        let taken = left.min(count);
        self.left.store(left - taken, atomic::Ordering::SeqCst);
        taken
    }
}

struct Ways {
    up: Way,
    down: Way,
    holds: atomic::AtomicBool,
}

impl Ways {
    fn pass(&self, way: &Way, mut from: net::TcpStream, mut to: net::TcpStream) -> io::Result<()> {
        use std::{
            io::{Read as _, Write as _},
            net::Shutdown,
        };
        let mut bytes = [0; 65536];
        loop {
            let count = from.read(&mut bytes)?;
            if count == 0 {
                break;
            }
            way.came.fetch_add(count, atomic::Ordering::SeqCst);
            let taken = way.take(count);
            way.count.fetch_add(taken, atomic::Ordering::SeqCst);
            to.write_all(&bytes[..taken])?;
            if way.left.load(atomic::Ordering::SeqCst) == 0 {
                while self.holds.load(atomic::Ordering::SeqCst) {
                    use std::{thread::park_timeout, time::Duration};
                    park_timeout(Duration::from_millis(5));
                }
                break;
            }
        }
        let _ = from.shutdown(Shutdown::Both);
        to.shutdown(Shutdown::Both)
    }
}

/// a loopback TCP proxy that counts bytes and can cut either direction or delay closing at the upstream limit
pub struct Relay {
    pub port: u16,
    ways: sync::Arc<Ways>,
}

impl Relay {
    pub fn start(to: u16) -> io::Result<Self> {
        use std::{net::TcpListener, thread::spawn};
        let door = TcpListener::bind(("127.0.0.1", 0))?;
        let port = door.local_addr()?.port();
        let ways = sync::Arc::new(Ways {
            up: Way::new(),
            down: Way::new(),
            holds: atomic::AtomicBool::new(false),
        });
        let all = ways.clone();
        spawn(move || {
            for peer in door.incoming().flatten() {
                let Ok(server) = net::TcpStream::connect(("127.0.0.1", to)) else {
                    continue;
                };
                let (Ok(back), Ok(answer)) = (peer.try_clone(), server.try_clone()) else {
                    continue;
                };
                let (one, two) = (all.clone(), all.clone());
                spawn(move || one.pass(&one.up, peer, server));
                spawn(move || two.pass(&two.down, answer, back));
            }
        });
        Ok(Self { port, ways })
    }

    pub fn open(&self) {
        self.ways.holds.store(false, atomic::Ordering::SeqCst);
        for way in [&self.ways.up, &self.ways.down] {
            way.left.store(Way::OPEN, atomic::Ordering::SeqCst);
            way.came.store(0, atomic::Ordering::SeqCst);
            way.count.store(0, atomic::Ordering::SeqCst);
        }
    }

    pub fn cut(&self, cut: crate::Cut) {
        self.open();
        match cut {
            crate::Cut::Never => {}
            crate::Cut::Up(count) => self.up(count),
            crate::Cut::Down(count) => self.down(count),
            crate::Cut::Hold(count, _) => self.hold(count),
        }
    }

    pub fn up(&self, count: usize) {
        self.ways.up.left.store(count, atomic::Ordering::SeqCst);
    }

    pub fn down(&self, count: usize) {
        self.ways.down.left.store(count, atomic::Ordering::SeqCst);
    }

    pub fn hold(&self, count: usize) {
        self.ways.holds.store(true, atomic::Ordering::SeqCst);
        self.up(count);
    }

    pub fn came(&self) -> usize {
        self.ways.up.came.load(atomic::Ordering::SeqCst)
    }

    pub fn counts(&self) -> (usize, usize) {
        let count = |way: &Way| way.count.load(atomic::Ordering::SeqCst);
        (count(&self.ways.up), count(&self.ways.down))
    }
}
