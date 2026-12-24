mod hit;
mod kinds;
mod peers;
mod world;

use dope_sys::ring;
use std::{fs, io::Read as _, time};

/// open files of this process; `all`: unnamed ones too
fn census(all: bool) -> usize {
    use std::fs::{read_dir, read_link};
    let files = read_dir("/proc/self/fd").expect("files");
    let names = files.flat_map(|file| read_link(file.expect("file").path()));
    names
        .filter(|name| all || !name.to_string_lossy().ends_with(" (deleted)"))
        .count()
}

/// whether its reads complete at once, not on a kernel thread
fn is_prompt(file: &fs::File) -> bool {
    use libc::iovec;
    let mut byte = 0u8;
    let into = iovec {
        iov_base: (&raw mut byte).cast(),
        iov_len: 1,
    };
    // SAFETY: one byte that stays until the call is over
    unsafe {
        use libc::{RWF_NOWAIT, preadv2};
        use std::os::fd::AsRawFd as _;
        preadv2(file.as_raw_fd(), &raw const into, 1, 0, RWF_NOWAIT) == 1
    }
}

/// runs one worker with all kinds under load; returns how long it took to stop
fn world<K: ring::raw::Kernel>(
    is_crowd: bool,
    bytes: &[u8],
    file: fs::File,
    hit: &hit::Hit,
) -> time::Duration {
    use crate::peers::{listen, pair, peer, socket};
    use std::thread;
    let (disk, memory) = bytes.split_at(kinds::MB);
    let tcp = listen();
    {
        use dope_sys::socket::option::Kind;
        use libc::{SO_SNDBUF, SOL_SOCKET};
        use std::os::fd::AsFd;
        Kind::set(tcp.as_fd(), SOL_SOCKET, SO_SNDBUF, &[16_384]).expect("send buffer");
    }
    let at = tcp.local_addr().expect("address");
    let name = {
        use std::{
            os::{linux::net::SocketAddrExt, unix::net::SocketAddr},
            process::id,
        };
        SocketAddr::from_abstract_name(format!("native-{}", id())).expect("name")
    };
    let udp = socket();
    let to = udp.local_addr().expect("address");
    let [good, bad] = [listen(), listen()];
    let [watch, stop] = pair();
    let world = {
        use std::os::unix::net::UnixListener;
        world::World {
            tcp,
            unix: UnixListener::bind_addr(&name).expect("bind"),
            udp,
            stop,
            good: good.local_addr().expect("server"),
            bad: bad.local_addr().expect("server"),
            file,
            bytes: memory,
        }
    };
    thread::scope(|scope| {
        use crate::peers::{STALL, hear, poll, say};
        use libc::{POLLIN, pthread_t};
        // dropped by a failing check, which stops the worker
        let mut watch = watch;
        let worker = scope.spawn(move || world.run::<K>());
        let mut id = [0; size_of::<pthread_t>()];
        watch.read_exact(&mut id).expect("ready");
        let id = <pthread_t>::from_ne_bytes(id);
        while poll(&watch, POLLIN, 1) == 0 {
            hit.send(id);
        }
        hear(&mut watch, b"+");
        if is_crowd {
            thread::scope(|scope| {
                use crate::peers::{asks, door, echo, load, pipes, signal, stuck};
                scope.spawn(|| echo(at));
                scope.spawn(|| pipes(at));
                scope.spawn(|| door(&name));
                scope.spawn(|| asks(at, &good, &bad));
                scope.spawn(|| load(at, disk, memory));
                scope.spawn(|| signal(at, || hit.send(id)));
                for id in 0..4 {
                    use crate::peers::mail;
                    scope.spawn(move || mail(to, id));
                }
                stuck(at);
            });
        }
        let count = if is_crowd {
            200
        } else {
            use crate::kinds::WINDOWS;
            WINDOWS * 2
        };
        let mut busy: Vec<_> = (0..count).map(|_| peer(at)).collect();
        let orders = [(b"mem", memory), (b"fil", disk)];
        for (peer, (order, _)) in busy.iter_mut().zip(orders.iter().cycle()) {
            say(peer, *order);
        }
        for (peer, (_, bytes)) in busy.iter_mut().zip(orders.iter().cycle()) {
            hear(peer, &bytes[..1]);
        }
        let start = time::Instant::now();
        say(&mut watch, b"-");
        hear(&mut watch, b"-");
        drop(busy);
        let (end, stats) = worker.join().expect("worker");
        let span = end.duration_since(start);
        assert!(span < STALL, "{span:?}");
        assert_eq!(stats.late, if is_crowd { [50, 1] } else { [0, 0] });
        if is_crowd {
            assert_eq!(stats.mail, 4000);
            assert!(stats.ticks > 1);
        }
        span
    })
}

/// an unnamed file that holds `bytes`
fn store(bytes: &[u8]) -> fs::File {
    use libc::O_TMPFILE;
    use std::{fs::OpenOptions, io::Write as _, os::unix::fs::OpenOptionsExt as _};
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(O_TMPFILE)
        .open(env!("CARGO_TARGET_TMPDIR"))
        .expect("file");
    file.write_all(bytes).expect("contents");
    file
}

/// ten workers in a row leak no file and no page
#[test]
fn whole() {
    use dope::native::{Look, Polled, Sleep};
    let start = time::Instant::now();
    let base = census(true);
    let hit = hit::Hit::new();
    let bytes: Vec<_> = (0..2 * kinds::MB)
        .map(|n| (n ^ (n >> 8) ^ (n >> 16)) as u8)
        .collect();
    let file = store(&bytes[..kinds::MB]);
    // a read under way outlives its worker with its file: counted only if reads complete at once
    let all = is_prompt(&file);
    let active = census(all);
    let mut peak = time::Duration::ZERO;
    for n in 0..10 {
        use dope::native::Engine;
        let file = file.try_clone().expect("file");
        peak = peak.max(world::<Engine>(n == 0, &bytes, file, &hit));
        assert_eq!(active, census(all), "world {n}");
    }
    drop(file);
    assert!(!all || base == census(true));
    let span = start.elapsed();
    eprintln!("10 worlds, {base} fds, longest stop {peak:?}, total {span:?}");
    assert!(span < time::Duration::from_secs(30));
    // here a kernel thread always reads, so files are not counted
    world::<Polled<Look>>(true, &bytes, store(&bytes[..kinds::MB]), &hit);
    world::<Polled<Sleep>>(true, &bytes, store(&bytes[..kinds::MB]), &hit);
}
