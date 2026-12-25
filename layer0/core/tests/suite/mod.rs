use crate::common;
use dope_sys::{ring, socket};
use std::os::fd;

pub mod accept;
pub mod buffers;
pub mod device;
pub mod files;
pub mod stream;

pub struct Rig<K: ring::raw::Kernel> {
    pub port: ring::raw::Port<K>,
}

const PLAN: ring::Plan = common::Setup::plan::<8, 16, 16>();

impl<K: ring::raw::Kernel> Rig<K> {
    pub fn open() -> Self {
        let port = ring::raw::Port::open(&PLAN).expect("open");
        Self { port }
    }

    pub fn install<const SLOT: u32>(&mut self, file: impl fd::AsFd) {
        let slot = const {
            use std::num::NonZeroU32;
            NonZeroU32::new(SLOT).expect("nonzero fixed slot")
        };
        self.port
            .install(slot, file.as_fd())
            .expect("install in fixed slot");
    }

    pub fn push(&mut self, entry: ring::raw::Entry) {
        // SAFETY: a counted place and memory that the test keeps until the last return
        unsafe { self.port.entries().push(entry) };
    }

    pub fn enter(&mut self, until: ring::raw::Until) {
        self.port.enter(until);
    }

    fn next(&mut self) -> (u64, i32, u32) {
        loop {
            if let Some(head) = self.port.batch(0).front() {
                let (row, _) = head.take();
                return (row.word, row.value, row.flags);
            }
            self.port.enter(ring::raw::Until::Event);
        }
    }

    pub fn both(&mut self, mut rows: [(u64, i32); 2]) {
        let mut got = [(); 2].map(|()| {
            let (word, value, _) = self.next();
            (word, value)
        });
        got.sort_unstable();
        rows.sort_unstable();
        assert_eq!(got, rows);
    }

    pub fn quiet(&mut self) {
        use std::{thread::sleep, time::Duration};

        self.port.enter(ring::raw::Until::Commit);
        sleep(Duration::from_millis(5));
        self.port.enter(ring::raw::Until::Commit);
        let back = self.port.batch(0).front().map(|head| head.take().0.word);
        assert_eq!(back, None, "nothing was to return");
    }
}

pub fn fixed(code: u8, slot: i32, word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::TABLE;

    ring::raw::Entry {
        code,
        flags: TABLE,
        file: slot,
        word,
        ..ring::raw::Entry::new(0, 0)
    }
}

pub fn recv(slot: i32, buf: &mut [u8], word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::RECV;

    ring::raw::Entry {
        address: buf.as_mut_ptr() as u64,
        length: buf.len() as u32,
        ..fixed(RECV, slot, word)
    }
}

pub fn send(slot: i32, buf: &[u8], word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::SEND;
    use libc::MSG_NOSIGNAL;

    ring::raw::Entry {
        address: buf.as_ptr() as u64,
        length: buf.len() as u32,
        options: MSG_NOSIGNAL as u32,
        ..fixed(SEND, slot, word)
    }
}

pub fn dial(to: &socket::Addr<'_>, slot: i32, word: u64) -> ring::raw::Entry {
    let name = to.as_bytes();
    ring::raw::Entry {
        address: name.as_ptr() as u64,
        offset: name.len() as u64,
        ..fixed(ring::raw::CONNECT, slot, word)
    }
}

pub fn end(slot: i32, word: u64) -> ring::raw::Entry {
    use dope_sys::ring::raw::SHUTDOWN;
    use libc::SHUT_RDWR;

    ring::raw::Entry {
        length: SHUT_RDWR as u32,
        ..fixed(SHUTDOWN, slot, word)
    }
}

pub fn reset(slot: i32, word: u64) -> ring::raw::Entry {
    use libc::AF_UNSPEC;
    const ADDRESS: &[u8; 16] = &[AF_UNSPEC as u8; 16];

    let entry = fixed(ring::raw::CONNECT, slot, word);
    ring::raw::Entry {
        address: ADDRESS.as_ptr() as u64,
        offset: ADDRESS.len() as u64,
        flags: entry.flags | ring::raw::SILENT,
        ..entry
    }
}

pub fn close(slot: i32) -> ring::raw::Entry {
    use dope_sys::ring::raw::CLOSE;

    ring::raw::Entry {
        code: CLOSE,
        flags: ring::raw::SILENT,
        index: slot as u32 + 1,
        word: 98,
        ..ring::raw::Entry::new(0, 0)
    }
}
