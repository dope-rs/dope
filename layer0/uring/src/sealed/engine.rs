use crate::sealed::calls;
use dope_sys::{
    kernel, ring,
    socket::{self, option},
};
use linux_raw_sys::io_uring;
use std::{
    os::fd::{self, AsRawFd as _},
    ptr,
    sync::atomic,
};

const HEAD: usize = 4096;

/// an io_uring instance
pub struct Engine {
    index: u32,
    file: fd::OwnedFd,
    pub(super) flags: ring::raw::Index,
    lost: ring::raw::Index,
    pub(super) memory: Vec<ring::raw::Memory>,
    asks: Asks,
}

struct Asks {
    at: usize,
    left: u16,
    found: bool,
}

impl Asks {
    const CODES: [u8; 9] = [
        ring::raw::RECV,
        ring::raw::SEND,
        ring::raw::SENDMSG,
        ring::raw::ACCEPT,
        ring::raw::RECVMSG,
        ring::raw::POLL,
        ring::raw::CONNECT,
        ring::raw::READ,
        ring::raw::WRITE,
    ];
    const ALL: u16 = (1 << Self::CODES.len()) - 1;

    fn code(&mut self) -> Option<u8> {
        let count = Self::CODES.len();
        let next = (self.at..self.at + count).map(|at| at % count);
        self.at = next.into_iter().find(|at| self.left & 1 << at != 0)?;
        Some(Self::CODES[self.at])
    }
}

// SAFETY: it is io_uring itself
unsafe impl ring::raw::Kernel for Engine {
    const STAGE: i32 = libc::O_TMPFILE | libc::O_RDWR | libc::O_CLOEXEC;
    const AWAY: bool = false;

    fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), ring::Refuse> {
        let (ring, queues, _) = Self::make::<true>(plan, [0; 3])?;
        Ok((ring, queues))
    }

    fn check(port: &mut ring::raw::Port<Self>) -> Result<(), ring::Refuse> {
        use crate::sealed::ground::known;
        known(port)
    }

    fn enter(&mut self, count: u32, until: ring::raw::Until) -> Result<u32, kernel::Error> {
        use crate::sealed::calls::PLAIN;
        let due;
        let arg;
        let (wait, flags, record) = match until {
            ring::raw::Until::Taken => (0, io_uring::IORING_ENTER_REGISTERED_RING, None),
            ring::raw::Until::Commit => {
                use linux_raw_sys::io_uring::IORING_SQ_TASKRUN;
                const WAITS: u32 = IORING_SQ_TASKRUN | io_uring::IORING_SQ_CQ_OVERFLOW;
                let flags = self.flags.word().load(atomic::Ordering::Relaxed);
                if count == 0 && flags & WAITS == 0 {
                    return Ok(0);
                }
                (0, PLAIN, None)
            }
            ring::raw::Until::Event => (1, PLAIN, None),
            ring::raw::Until::At(at) => {
                use crate::sealed::calls::TIMED;
                use linux_raw_sys::io_uring::io_uring_getevents_arg;
                due = at;
                arg = io_uring_getevents_arg {
                    sigmask: 0,
                    sigmask_sz: 0,
                    min_wait_usec: 0,
                    ts: calls::address(&raw const due),
                };
                (1, PLAIN | TIMED, Some(&arg))
            }
        };
        match calls::enter(self.index, [count, wait], flags, record) {
            Err(
                kernel::Error::EINTR
                | kernel::Error::ETIME
                | kernel::Error::EAGAIN
                | kernel::Error::EBUSY,
            ) => Ok(0),
            taken => taken,
        }
    }

    fn is_whole(&self) -> bool {
        let [flags, lost] =
            [self.flags, self.lost].map(|index| index.word().load(atomic::Ordering::Acquire));
        if lost != 0 {
            kernel::raw::Native::invalid(format_args!("{lost} completions lost"));
        }
        flags & io_uring::IORING_SQ_CQ_OVERFLOW == 0
    }

    fn install(&mut self, slot: u32, file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use crate::sealed::calls::{Order, register, update};
        let raw = file.as_raw_fd();
        let mut one = update(slot, calls::address(&raw const raw));
        register(&self.file, Order::File(&mut one))?;
        Ok(())
    }

    fn socket(
        &mut self,
        slot: u32,
        domain: socket::Domain,
        options: &option::Values,
    ) -> Result<(), kernel::Error> {
        use crate::Host;
        use dope_sys::socket::Prepare as _;
        use std::os::fd::AsFd as _;
        let file = Host::stream(domain, options)?;
        self.install(slot, file.as_fd())
    }

    fn provide(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        use crate::sealed::calls::provide;
        let rows = provide(&self.file, group, count)?;
        let base = rows.base().cast();
        self.memory.push(rows);
        Ok(base)
    }

    fn recall(&mut self) -> ring::raw::Recall {
        loop {
            use crate::sealed::calls::cancel;
            use std::time::Instant;
            let Some(code) = self.asks.code() else {
                use std::mem::take;
                self.asks.left = Asks::ALL;
                if take(&mut self.asks.found) {
                    continue;
                }
                return ring::raw::Recall::Rest;
            };
            let begun = Instant::now();
            match cancel(&self.file, code) {
                Err(kernel::Error::ENOENT) => self.asks.left &= !(1 << self.asks.at),
                Err(kernel::Error::ETIME) => return ring::raw::Recall::Runs,
                Ok(_) | Err(kernel::Error::EAGAIN | kernel::Error::EINTR) => {
                    use std::time::Duration;
                    self.asks.found = true;
                    if begun.elapsed() > Duration::from_micros(5) {
                        self.asks.at += 1;
                    }
                    return ring::raw::Recall::Taken;
                }
                Err(cause) => {
                    kernel::raw::Native::invalid(format_args!("ring recall {code} {cause}"))
                }
            }
        }
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        use crate::sealed::calls::give;
        give(&self.file, self.index);
    }
}

impl Engine {
    /// with the kernel's head of the entries, then our head and the kernel's tail of the returns
    #[inline(always)]
    pub(super) fn make<const HERE: bool>(
        plan: &ring::Plan,
        way: [u32; 3],
    ) -> Result<(Self, ring::raw::Queues, [ring::raw::Index; 3]), ring::Refuse> {
        use crate::sealed::{
            calls::{index, setup, table},
            ground::system,
        };
        use dope_sys::ring::raw::{Cell, Return};
        system()?;
        let entries = plan.entries.bytes::<Cell>();
        let returns = plan.returns.bytes::<Return>();
        let cells = ring::raw::Memory::reserve(entries).map_err(ring::Refuse::Memory)?;
        let rows = ring::raw::Memory::reserve(HEAD + returns).map_err(ring::Refuse::Memory)?;
        let (file, params) = setup::<HERE>(plan, way, &cells, &rows)?;
        table(&file, plan)?;
        let index = index(&file)?;
        // SAFETY: the kernel gave these offsets into the mapping, and each side gets one plane
        let (sq, cq, words, [flags, lost]) = unsafe {
            use dope_sys::ring::raw::Plane;
            let base = rows.base();
            let at = |offset: u32| ring::raw::Index::new(base.add(offset as usize).cast());
            let (sq, cq) = (params.sq_off, params.cq_off);
            let row = base.add(cq.cqes as usize).cast();
            (
                Plane::new(cells.base().cast(), plan.entries, at(sq.tail), at(sq.head)),
                Plane::new(row, plan.returns, at(cq.head), at(cq.tail)),
                [sq.head, cq.head, cq.tail].map(at),
                [sq.flags, cq.overflow].map(at),
            )
        };
        let engine = Self {
            index,
            file,
            flags,
            lost,
            memory: vec![cells, rows],
            asks: Asks {
                at: 0,
                left: Asks::ALL,
                found: false,
            },
        };
        Ok((engine, ring::raw::Queues::new(sq, cq), words))
    }

    #[inline]
    pub(super) fn wake(&self) -> Result<(), kernel::Error> {
        use linux_raw_sys::io_uring::IORING_ENTER_SQ_WAKEUP;
        let flags = io_uring::IORING_ENTER_REGISTERED_RING | IORING_ENTER_SQ_WAKEUP;
        calls::enter(self.index, [0; 2], flags, None).map(drop)
    }

    /// closes the ring and everything in its table
    ///
    /// # Safety
    ///
    /// the engine is not used or dropped afterwards
    #[inline]
    pub(super) unsafe fn close(&mut self) {
        use crate::sealed::calls::leave;
        leave(&self.file, self.index);
        // SAFETY: the only owner of the descriptor, which is not dropped again
        drop(unsafe {
            use std::ptr::read;
            read(&raw const self.file)
        });
    }
}
