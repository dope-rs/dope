use dope_sys::{
    kernel,
    ring::{self, soft},
    socket::{self, option},
};
use std::{cell, io, num, os::fd, ptr};

thread_local! {
    static LOG: cell::RefCell<Vec<&'static str>> = const { cell::RefCell::new(Vec::new()) };
    static STARVED: cell::Cell<bool> = const { cell::Cell::new(false) };
    static LEFT: cell::RefCell<Vec<ring::raw::Recall>> = const { cell::RefCell::new(Vec::new()) };
    static LATE: cell::Cell<u32> = const { cell::Cell::new(0) };
}

const PLACE: num::NonZeroU32 = num::NonZeroU32::MIN;

fn note(word: &'static str) {
    LOG.with_borrow_mut(|log| log.push(word));
}

fn log() -> Vec<&'static str> {
    LOG.take()
}

struct Played {
    rows: soft::Rows,
    late: Vec<ring::raw::Return>,
}

// SAFETY: one thread for both sides and no entry that names memory
unsafe impl ring::raw::Kernel for Played {
    const STAGE: i32 = 0;
    const AWAY: bool = false;

    fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), ring::Refuse> {
        let (rows, queues) = soft::Rows::open(plan).map_err(ring::Refuse::Memory)?;
        let late = Vec::new();
        Ok((Self { rows, late }, queues))
    }

    fn enter(&mut self, count: u32, _: ring::raw::Until) -> Result<u32, kernel::Error> {
        note("enter");
        if STARVED.get() {
            return Ok(0);
        }
        for _ in 0..count {
            use dope_sys::ring::soft::Taken;
            let mut rest = self.rows.next();
            assert!(rest.is_some(), "published");
            let is_many = |taken: &Taken| ring::raw::Entry::from(taken).is_many();
            for count in [2, 4] {
                let Some(mut taken) = rest else { break };
                let done = if is_many(&taken) {
                    let flags = taken.advance(0x9876_0001, count);
                    taken.answer(count as i32, flags)
                } else {
                    taken.answer(0, 0)
                };
                self.late.extend(done.0);
                rest = done.1;
            }
            assert!(rest.is_none(), "answered to the end");
        }
        let wait = LATE.get();
        LATE.set(wait.saturating_sub(1));
        for row in self
            .late
            .extract_if(.., |row| wait == 0 || row.word & ring::raw::LENT == 0)
        {
            self.rows.answer(row).expect("room");
        }
        Ok(count)
    }

    fn is_whole(&self) -> bool {
        true
    }

    fn install(&mut self, _: u32, _: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        note("install");
        Ok(())
    }

    fn socket(
        &mut self,
        _: u32,
        _: socket::Domain,
        _: &option::Values,
    ) -> Result<(), kernel::Error> {
        note("socket");
        Ok(())
    }

    fn provide(
        &mut self,
        _: u16,
        _: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        Ok(ptr::NonNull::dangling())
    }

    fn recall(&mut self) -> ring::raw::Recall {
        let Some(left) = LEFT.with_borrow_mut(Vec::pop) else {
            return ring::raw::Recall::Over;
        };
        note("recall");
        left
    }
}

impl Drop for Played {
    fn drop(&mut self) {
        note("close");
    }
}

fn open() -> ring::raw::Port<Played> {
    let plan = ring::Plan {
        entries: ring::Depth::fixed::<4>(),
        returns: ring::Depth::fixed::<8>(),
        files: num::NonZeroU32::MIN,
    };
    ring::raw::Port::open(&plan).expect("open")
}

fn push(port: &mut ring::raw::Port<Played>, word: u64) {
    use dope_sys::ring::raw::CLOSE;
    let entry = ring::raw::Entry {
        word,
        ..ring::raw::Entry::new(CLOSE, 0)
    };
    // SAFETY: a counted place and an entry that names no memory
    unsafe { port.entries().push(entry) };
}

/// a multishot receive reports MORE until it has all it asked for
#[test]
fn many() {
    use dope_sys::ring::raw::{MANY, RECV};
    let mut port = open();
    let entry = ring::raw::Entry {
        priority: MANY,
        index: 5,
        ..ring::raw::Entry::new(RECV, 0)
    };
    // SAFETY: a counted place and an entry that names no memory
    unsafe { port.entries().push(entry) };
    port.enter(ring::raw::Until::Commit);
    for (value, flags, buffer) in [(2, 0x9876_0003, 0x9876), (4, 0x9876_0001, 0x9876)] {
        let row = port.batch(0).front().expect("landed").take().0;
        assert_eq!(
            (row.value, row.flags, row.buffer()),
            (value, flags, Some(buffer))
        );
    }
}

fn take(port: &mut ring::raw::Port<Played>) -> Option<u64> {
    port.batch(0).front().map(|head| head.take().0.word)
}

#[test]
fn order() {
    use std::os::fd::AsFd as _;
    let mut port = open();
    push(&mut port, 1);
    assert_eq!(port.room(), 3);
    port.install(PLACE, io::stdin().as_fd()).expect("install");
    port.install(PLACE, io::stdin().as_fd()).expect("install");
    assert_eq!(
        (log(), port.room()),
        (vec!["enter", "install", "install"], 4)
    );
    push(&mut port, 2);
    let plain = option::Values {
        unsent: None,
        alive: None,
        room: None,
    };
    port.socket(PLACE, socket::Domain::Inet4, &plain)
        .expect("socket");
    assert_eq!((log(), port.room()), (vec!["enter", "socket"], 4));
}

#[test]
fn starved() {
    use std::os::fd::AsFd as _;
    let mut port = open();
    push(&mut port, 1);
    STARVED.set(true);
    let refused = port.install(PLACE, io::stdin().as_fd());
    assert_eq!(refused, Err(kernel::Error::EAGAIN));
    STARVED.set(false);
    port.install(PLACE, io::stdin().as_fd()).expect("install");
    assert_eq!(log(), ["enter", "enter", "install"]);
}

#[test]
fn pass() {
    use std::os::fd::AsFd as _;
    let mut port = open();
    push(&mut port, 1);
    port.enter(ring::raw::Until::Event);
    push(&mut port, 2);
    port.install(PLACE, io::stdin().as_fd()).expect("install");
    assert!(!port.is_told() && !port.is_empty());
    assert_eq!(take(&mut port), Some(1));
    assert!(port.is_told() && !port.is_empty());
    assert_eq!(take(&mut port), Some(2));
    assert!(port.is_empty());
}

#[test]
fn shown() {
    use std::mem::ManuallyDrop;
    let mut port = open();
    // SAFETY: a counted place and an entry that names no memory
    unsafe {
        port.entries()
            .lend(ring::raw::Entry::new(ring::raw::READ, 0))
    };
    push(&mut port, 1);
    port.enter(ring::raw::Until::Event);
    let _ = port.batch(0).front();
    let _ = ManuallyDrop::new(port.batch(0).front());
    assert_eq!(
        port.batch(0).front().map(|head| head.as_ref().word),
        Some(ring::raw::LENT)
    );
    LEFT.set(vec![ring::raw::Recall::Rest]);
    drop(port);
    assert_eq!(log(), ["enter", "recall", "close"]);
}

#[test]
fn end() {
    drop(open());
    assert_eq!(log(), ["close"]);
}

#[test]
fn recall() {
    let turns = |count| ["enter", "recall"].repeat(count);
    for (left, late, count) in [
        (vec![ring::raw::Recall::Over], 9, 1),
        (vec![ring::raw::Recall::Rest], 0, 1),
        (
            vec![
                ring::raw::Recall::Rest,
                ring::raw::Recall::Runs,
                ring::raw::Recall::Taken,
            ],
            0,
            3,
        ),
        (
            vec![
                ring::raw::Recall::Rest,
                ring::raw::Recall::Rest,
                ring::raw::Recall::Rest,
                ring::raw::Recall::Runs,
            ],
            3,
            4,
        ),
    ] {
        let mut port = open();
        push(&mut port, 1);
        // SAFETY: a counted place and an entry that names no memory
        unsafe {
            port.entries()
                .lend(ring::raw::Entry::new(ring::raw::READ, 0))
        };
        LEFT.set(left);
        LATE.set(late);
        port.flush();
        drop(port);
        let mut log = log();
        assert_eq!(log.pop(), Some("close"));
        assert_eq!(log, turns(count));
        assert!(LEFT.take().is_empty());
    }
}
