use dope_sys::{ring, thread::affinity};
use std::{num, os::unix::net, time};

const PLAN: ring::Plan = {
    use dope_sys::ring::Depth;
    ring::Plan {
        entries: Depth::fixed::<8>(),
        returns: Depth::fixed::<16>(),
        files: num::NonZeroU32::MIN,
    }
};

type Looks = native::Polled<native::Look>;

/// the last CPU this program may use
fn cpu() -> affinity::Cpu {
    use dope_sys::thread::Thread as _;
    let mut cpus = native::Host::current().expect("the CPUs of this program");
    cpus.next_back().expect("one of them")
}

const fn thread(cpu: affinity::Cpu) -> native::Thread {
    native::Thread {
        plan: PLAN,
        cpu,
        idle: num::NonZeroU32::MIN,
    }
}

/// the allowed CPUs of each polling thread of this process
fn threads() -> Vec<String> {
    use std::fs::read_dir;
    let mut found = Vec::new();
    for task in read_dir("/proc/self/task").expect("threads") {
        use std::fs::read_to_string;
        let path = task.expect("thread").path().join("status");
        let Ok(text) = read_to_string(path) else {
            continue;
        };
        // behind it stands the number of its maker, as it is outside of a container
        if text.starts_with("Name:\tiou-sqp-") {
            let mut lines = text.lines();
            let line = lines.find_map(|line| line.strip_prefix("Cpus_allowed_list:"));
            found.push(line.expect("its CPUs").trim().to_owned());
        }
    }
    found
}

/// sends one by one, sometimes after a rest in which the thread falls asleep
fn rounds<K: ring::raw::Kernel>()
where
    native::Thread: ring::raw::Open<K>,
{
    let cpu = cpu();
    let mut port = ring::raw::Port::<K>::open(&thread(cpu)).expect("open");
    let (own, mut peer) = net::UnixStream::pair().expect("pair");
    for word in 1..=20 {
        use dope_sys::ring::raw::SEND;
        use std::{io::Read as _, os::fd::AsRawFd as _};
        let send = ring::raw::Entry {
            address: b"x".as_ptr().expose_provenance() as u64,
            length: 1,
            word,
            ..ring::raw::Entry::new(SEND, own.as_raw_fd())
        };
        // SAFETY: a free place and a static byte
        unsafe { port.entries().push(send) };
        port.enter(ring::raw::Until::Event);
        let row = port.batch(0).front().map(|head| head.take().0);
        let row = row.expect("the return of the send");
        assert_eq!((row.word, row.value), (word, 1));
        peer.read_exact(&mut [0]).expect("a letter");
        if word % 5 == 0 {
            use std::thread::sleep;
            sleep(time::Duration::from_millis(40));
        }
    }
    assert_eq!(threads(), [u64::from(cpu).to_string()]);
}

/// started by `asleep`, for it counts the threads of its process
#[test]
#[ignore = "a child"]
fn alone() {
    rounds::<native::Polled<native::Sleep>>();
    rounds::<Looks>();
    assert!(threads().is_empty(), "a thread outlives its ring");
}

#[test]
fn asleep() {
    use std::{env::current_exe, process::Command};
    let mut child = Command::new(current_exe().expect("this program"));
    let done = child.args(["--exact", "alone", "--ignored"]).output();
    let done = done.expect("a child");
    assert!(done.status.success(), "{done:?}");
}

/// more entries than the queue holds: none is lost or reordered
#[test]
fn full() {
    use std::os::fd::AsRawFd as _;
    const COUNT: u64 = 100_000;
    let mut port = ring::raw::Port::<Looks>::open(&PLAN).expect("open");
    let (own, _peer) = net::UnixStream::pair().expect("pair");
    let (mut asked, mut told, mut waits) = (0, 0, 0);
    while told < COUNT {
        while asked < COUNT && port.room() != 0 {
            let poll = ring::raw::Entry {
                options: libc::POLLOUT as u32,
                word: asked,
                ..ring::raw::Entry::new(ring::raw::POLL, own.as_raw_fd())
            };
            // SAFETY: a free place and an entry that lends nothing
            unsafe { port.entries().push(poll) };
            asked += 1;
        }
        waits += u64::from(port.room() == 0);
        port.enter(ring::raw::Until::Commit);
        while let Some(head) = port.batch(0).front() {
            assert_eq!(head.take().0.word, told);
            told += 1;
        }
    }
    assert!(waits > COUNT / 100, "the queue was full {waits} times");
}

/// fills the queue of returns and reads it while eight more come
fn crowd<K: ring::raw::Kernel>() {
    use std::os::fd::AsRawFd as _;
    let mut port = ring::raw::Port::<K>::open(&PLAN).expect("open");
    let (own, _peer) = net::UnixStream::pair().expect("pair");
    let (mut asked, mut told) = (0, 0);
    for round in 0..20_000 {
        for part in 1..=3 {
            while port.room() < 8 {
                port.enter(ring::raw::Until::Taken);
            }
            for _ in 0..8 {
                let poll = ring::raw::Entry {
                    options: libc::POLLOUT as u32,
                    word: asked,
                    ..ring::raw::Entry::new(ring::raw::POLL, own.as_raw_fd())
                };
                // SAFETY: a free place and an entry that lends nothing
                unsafe { port.entries().push(poll) };
                asked += 1;
            }
            port.enter(ring::raw::Until::Commit);
            while part == 2
                && let count = port.batch(0).count()
                && count.is_none_or(|count| count.made.wrapping_sub(count.read) < 16)
            {
                port.enter(ring::raw::Until::Commit);
            }
        }
        for _ in 0..round % 1000 {
            use std::hint::spin_loop;
            spin_loop();
        }
        while told < asked {
            let mut batch = port.batch(0);
            if batch.front().is_none() {
                port.enter(ring::raw::Until::Event);
                continue;
            }
            while let Some(head) = batch.front() {
                assert_eq!(head.take().0.word, told);
                told += 1;
            }
        }
    }
}

fn heard<K: ring::raw::Kernel>() {
    use std::{sync::mpsc::channel, thread::spawn};
    let (told, end) = channel();
    spawn(move || {
        crowd::<K>();
        let _ = told.send(());
    });
    let end = end.recv_timeout(time::Duration::from_secs(60));
    end.expect("a return that found no room is never heard");
}

/// a return that finds no room is heard, however the worker waits
#[test]
fn crowded() {
    heard::<native::Polled<native::Sleep>>();
    heard::<Looks>();
}

#[test]
fn absent() {
    use dope_sys::{
        kernel::Error,
        ring::Refuse,
        thread::affinity::{Cpus, Mask},
    };
    use std::num::NonZeroUsize;
    let mut numbers = 0..1024;
    let refused = numbers.find_map(|number| Some((number, native::Host::cpu(number).err()?)));
    let (number, why) = refused.expect("a number of no CPU of ours");
    assert_eq!(
        why.to_string(),
        format!("CPU {number} is not one of those that this program may use")
    );
    let most = NonZeroUsize::new(1024).expect("a count");
    let last = Cpus::<16>::new(Mask::first(most)).next_back();
    let port = ring::raw::Port::<Looks>::open(&thread(last.expect("the last")));
    assert_eq!(port.err(), Some(Refuse::Failed(Error::EINVAL)));
}
