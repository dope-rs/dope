use dope_sys::{ring, thread::affinity};
use std::{num, os::unix::net};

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

/// the allowed CPUs of each polling thread started by this thread
fn threads() -> Vec<String> {
    use std::fs::read_dir;
    // SAFETY: it takes no argument
    let number = unsafe {
        use libc::gettid;
        gettid()
    };
    let name = format!("Name:\tiou-sqp-{number}\n");
    let mut found = Vec::new();
    for task in read_dir("/proc/self/task").expect("threads") {
        use std::fs::read_to_string;
        let path = task.expect("thread").path().join("status");
        let Ok(text) = read_to_string(path) else {
            continue;
        };
        if text.starts_with(&name) {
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
            use std::{thread::sleep, time::Duration};
            sleep(Duration::from_millis(40));
        }
    }
    assert_eq!(threads(), [u64::from(cpu).to_string()]);
}

#[test]
fn asleep() {
    use native::Sleep;
    rounds::<native::Polled<Sleep>>();
    rounds::<Looks>();
    assert!(threads().is_empty(), "a thread outlives its ring");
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
            use dope_sys::ring::raw::POLL;
            use libc::POLLOUT;
            let poll = ring::raw::Entry {
                options: POLLOUT as u32,
                word: asked,
                ..ring::raw::Entry::new(POLL, own.as_raw_fd())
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
