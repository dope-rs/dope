use dope_sys::ring;
use std::{fs, num, os::unix::net, time};

#[test]
fn end() {
    direct::<native::Engine>("end");
    direct::<native::Polled<native::Look>>("look");
}

fn direct<K: ring::raw::Kernel>(name: &str) {
    use dope_sys::ring::raw::Memory;
    use libc::O_DIRECT;
    use std::{
        io::Write as _,
        os::{fd::AsRawFd as _, unix::fs::OpenOptionsExt as _},
        thread::sleep,
    };

    const BLOCK: usize = 1 << 20;
    const SIZE: usize = 64 * BLOCK;
    let memory = Memory::reserve(SIZE).expect("reserve");
    // SAFETY: the private zeroed mapping owns SIZE bytes and outlives all reads
    let bytes = unsafe { memory.base().cast::<[u8; SIZE]>().as_mut() };
    bytes.fill(0x5a);
    let path = path(name);
    let mut file = fs::File::create_new(&path).expect("create");
    file.write_all(bytes).expect("write");
    file.sync_all().expect("sync");
    drop(file);
    let file = fs::File::options()
        .read(true)
        .custom_flags(O_DIRECT)
        .open(&path)
        .expect("direct");
    let mut port = port::<K>(1);
    for (i, part) in bytes
        .as_chunks_mut::<BLOCK>()
        .0
        .iter_mut()
        .enumerate()
        .rev()
    {
        let read = ring::raw::Entry {
            offset: (i * BLOCK) as u64,
            address: part.as_mut_ptr().expose_provenance() as u64,
            length: BLOCK as u32,
            ..ring::raw::Entry::new(ring::raw::READ, file.as_raw_fd())
        };
        // SAFETY: 64 places and 64 disjoint blocks lent until the port closes
        unsafe { port.entries().lend(read) };
    }
    port.enter(ring::raw::Until::Commit);
    drop(port);
    bytes.fill(0);
    sleep(time::Duration::from_millis(400));
    let late = bytes.iter().position(|&byte| byte != 0);
    fs::remove_file(path).expect("remove");
    assert_eq!(late, None);
}

fn path(name: &str) -> String {
    use std::process::id;
    format!("{}/{name}-{}", env!("CARGO_TARGET_TMPDIR"), id())
}

fn port<K: ring::raw::Kernel>(files: u32) -> ring::raw::Port<K> {
    use dope_sys::ring::{Depth, Plan};
    let plan = Plan {
        entries: Depth::fixed::<64>(),
        returns: Depth::fixed::<64>(),
        files: num::NonZeroU32::new(files).expect("files"),
    };
    let mut port = ring::raw::Port::open(&plan).expect("open");
    // the thread of a polled ring frees the place of the first entry after its return
    port.flush();
    port
}

#[test]
fn late() {
    write::<native::Engine>("late");
    write::<native::Polled<native::Look>>("later");
}

fn write<K: ring::raw::Kernel>(name: &str) {
    use dope_sys::ring::raw::{ASYNC, WRITE};
    use std::{fs::read, os::fd::AsRawFd as _};
    let path = path(name);
    let file = fs::File::create_new(&path).expect("create");
    let mut bytes = vec![0x5au8; 256 << 20];
    let mut port = port::<K>(1);
    let write = ring::raw::Entry {
        flags: ASYNC,
        address: bytes.as_mut_ptr().expose_provenance() as u64,
        length: bytes.len() as u32,
        ..ring::raw::Entry::new(WRITE, file.as_raw_fd())
    };
    // SAFETY: a free place and bytes lent until the port closes
    unsafe { port.entries().lend(write) };
    port.enter(ring::raw::Until::Commit);
    while file.metadata().expect("size").len() == 0 {
        use std::thread::yield_now;
        yield_now();
    }
    drop(port);
    bytes.fill(0);
    let size = file.metadata().expect("size").len();
    let text = read(&path).expect("text");
    fs::remove_file(path).expect("remove");
    assert_eq!(size, text.len() as u64, "nothing is written after the end");
    assert_eq!(text.iter().position(|&byte| byte != 0x5a), None);
}

#[test]
fn quick() {
    let [own, look] = [
        least::<native::Engine>(),
        least::<native::Polled<native::Look>>(),
    ];
    assert!(own < time::Duration::from_millis(20), "{own:?}");
    assert!(look < time::Duration::from_secs(1), "{look:?}");
}

/// how long it takes to close a ring with many pending requests
fn least<K: ring::raw::Kernel>() -> time::Duration {
    use std::{
        io::Read as _,
        os::fd::{AsFd as _, AsRawFd as _},
    };
    let mut least = time::Duration::MAX;
    for _ in 0..5 {
        use dope_sys::ring::raw::{ACCEPT, POLL, RECV};
        use std::{io::pipe, net::TcpListener, time::Instant};
        let mut port = port::<K>(4);
        let mut bytes = [0u8; 2];
        let listener = TcpListener::bind("127.0.0.1:0").expect("listen");
        let address = listener.local_addr().expect("address");
        let (own, mut peer) = net::UnixStream::pair().expect("pair");
        let (reader, _writer) = pipe().expect("pipe");
        for (slot, file) in [(1, listener.as_fd()), (2, own.as_fd())] {
            let slot = num::NonZeroU32::new(slot).expect("slot");
            port.install(slot, file).expect("place");
        }
        drop((listener, own));
        let [first, second] = bytes
            .each_mut()
            .map(|byte| (&raw mut *byte).expose_provenance() as u64);
        for entry in [
            ring::raw::Entry::new(ACCEPT, 1),
            ring::raw::Entry::new(POLL, 1),
            ring::raw::Entry {
                address: first,
                length: 1,
                ..ring::raw::Entry::new(RECV, 2)
            },
        ] {
            use dope_sys::ring::raw::TABLE;
            let entry = ring::raw::Entry {
                flags: TABLE,
                ..entry
            };
            // SAFETY: a free place and a live byte lent until the port closes
            unsafe { port.entries().push(entry) };
        }
        let read = ring::raw::Entry {
            offset: u64::MAX,
            address: second,
            length: 1,
            ..ring::raw::Entry::new(ring::raw::READ, reader.as_raw_fd())
        };
        // SAFETY: a free place and a live byte lent until the port closes
        unsafe { port.entries().lend(read) };
        port.enter(ring::raw::Until::Commit);
        let begun = Instant::now();
        drop(port);
        least = least.min(begun.elapsed());
        // a polled ring closes its files one by one after its table is gone
        peer.set_nonblocking(!K::AWAY).expect("nonblocking");
        peer.set_read_timeout(Some(time::Duration::from_secs(1)))
            .expect("limit");
        assert_eq!(peer.read(&mut [0]).expect("the end"), 0);
        drop(TcpListener::bind(address).expect("the address is free"));
    }
    least
}

#[test]
fn rest() {
    bye::<native::Engine>();
    bye::<native::Polled<native::Look>>();
}

fn bye<K: ring::raw::Kernel>() {
    use dope_sys::ring::raw::SEND;
    use std::{io::Read as _, os::fd::AsRawFd as _};
    let mut port = port::<K>(1);
    let (own, mut peer) = net::UnixStream::pair().expect("pair");
    let send = ring::raw::Entry {
        address: b"bye".as_ptr().expose_provenance() as u64,
        length: 3,
        ..ring::raw::Entry::new(SEND, own.as_raw_fd())
    };
    // SAFETY: a free place and static bytes
    unsafe { port.entries().push(send) };
    port.flush();
    drop((port, own));
    let mut text = String::new();
    peer.read_to_string(&mut text).expect("text");
    assert_eq!(text, "bye");
}
