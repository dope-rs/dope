use crate::sealed::engine;
use dope_sys::{
    kernel, ring,
    socket::{self, option},
    thread::affinity,
};
use std::{hint, io, marker, mem, num, os::fd, ptr, sync::atomic};

/// io_uring with a kernel thread that reads the entries
pub struct Polled<W> {
    ring: mem::ManuallyDrop<engine::Engine>,
    /// reads EOF once the kernel has released the ring's file table
    end: io::PipeReader,
    /// the thread's head of the entries
    head: ring::raw::Index,
    /// our head and the kernel's tail of the returns
    come: [ring::raw::Index; 2],
    /// the head as last reported
    seen: u32,
    /// the tail up to which the thread was woken
    told: u32,
    wait: marker::PhantomData<W>,
}

/// spins, for a worker with a CPU of its own
pub enum Look {}

/// sleeps in the kernel until something comes
pub enum Sleep {}

/// a plan, the CPU of the polling thread, and how many milliseconds it spins before it sleeps
///
/// ```compile_fail,E0277
/// use dope_sys::ring::raw;
///
/// fn plain(thread: &native::Thread) {
///     let _ = raw::Port::<native::Engine>::open(thread);
/// }
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Thread {
    pub plan: ring::Plan,
    pub cpu: affinity::Cpu,
    pub idle: num::NonZeroU32,
}

/// how a worker waits for returns
pub trait Wait {
    /// returns when something in `come` is unread, or at the deadline
    fn wait(
        inner: &mut engine::Engine,
        come: &[ring::raw::Index; 2],
        until: ring::raw::Until,
    ) -> Result<(), kernel::Error>;
}

#[inline]
fn is_dry([read, made]: &[ring::raw::Index; 2]) -> bool {
    made.word().load(atomic::Ordering::Acquire) == read.word().load(atomic::Ordering::Relaxed)
}

impl Wait for Look {
    #[inline]
    fn wait(
        inner: &mut engine::Engine,
        come: &[ring::raw::Index; 2],
        until: ring::raw::Until,
    ) -> Result<(), kernel::Error> {
        use dope_sys::{System, ring::raw::Kernel as _};
        let end = match until {
            ring::raw::Until::At(at) => at.nanos(),
            _ => u64::MAX,
        };
        while is_dry(come) && System::mono() < end {
            // the kernel keeps returns that found no room until it is asked
            inner.enter(0, ring::raw::Until::Commit)?;
            hint::spin_loop();
        }
        Ok(())
    }
}

impl Wait for Sleep {
    #[inline]
    fn wait(
        inner: &mut engine::Engine,
        come: &[ring::raw::Index; 2],
        until: ring::raw::Until,
    ) -> Result<(), kernel::Error> {
        use dope_sys::ring::raw::Kernel as _;
        if is_dry(come) {
            inner.enter(0, until)?;
        }
        Ok(())
    }
}

impl<W> Polled<W> {
    fn make(
        plan: &ring::Plan,
        [flags, cpu, idle]: [u32; 3],
    ) -> Result<(Self, ring::raw::Queues), ring::Refuse> {
        use dope_sys::ring::raw::Kernel as _;
        use linux_raw_sys::io_uring::IORING_SETUP_SQPOLL;
        use std::{io::pipe, os::fd::AsFd as _};
        let way = [IORING_SETUP_SQPOLL | flags, cpu, idle];
        let (mut inner, queues, words) = engine::Engine::make::<false>(plan, way)?;
        let (end, far) = pipe().map_err(|cause| ring::Refuse::Files(cause.into()))?;
        let given = inner.install(0, far.as_fd());
        given.map_err(ring::Refuse::Files)?;
        let [head, read, made] = words;
        let polled = Self {
            ring: mem::ManuallyDrop::new(inner),
            end,
            head,
            come: [read, made],
            seen: 0,
            told: 0,
            wait: marker::PhantomData,
        };
        Ok((polled, queues))
    }

    /// wakes the thread if it sleeps
    fn call(&self) -> Result<(), kernel::Error> {
        use linux_raw_sys::io_uring::IORING_SQ_NEED_WAKEUP;
        use std::sync::atomic::fence;
        // pairs with the thread's barrier: either it sees our entry or we see that it sleeps
        fence(atomic::Ordering::SeqCst);
        if self.ring.flags.word().load(atomic::Ordering::Relaxed) & IORING_SQ_NEED_WAKEUP != 0 {
            self.ring.wake()?;
        }
        Ok(())
    }
}

// SAFETY: a failed send returns before the head moves, and drop waits until the kernel holds nothing
unsafe impl<W: Wait> ring::raw::Kernel for Polled<W> {
    const STAGE: i32 = <engine::Engine as ring::raw::Kernel>::STAGE;
    const AWAY: bool = true;

    /// on any CPU; the thread sleeps after a millisecond without work
    fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), ring::Refuse> {
        Self::make(plan, [0, 0, 1])
    }

    fn check(port: &mut ring::raw::Port<Self>) -> Result<(), ring::Refuse> {
        use crate::sealed::ground::known;
        known(port)
    }

    fn enter(&mut self, count: u32, until: ring::raw::Until) -> Result<u32, kernel::Error> {
        use std::mem::replace;
        let tail = self.seen.wrapping_add(count);
        if replace(&mut self.told, tail) != tail {
            self.call()?;
        }
        match until {
            ring::raw::Until::Taken => {
                while self.head.word().load(atomic::Ordering::Acquire) != tail {
                    hint::spin_loop();
                }
            }
            ring::raw::Until::Commit => {
                self.ring.enter(0, until)?;
            }
            ring::raw::Until::At(_) | ring::raw::Until::Event => {
                self.ring.enter(0, ring::raw::Until::Commit)?;
                W::wait(&mut self.ring, &self.come, until)?;
            }
        }
        let head = self.head.word().load(atomic::Ordering::Acquire);
        Ok(head.wrapping_sub(replace(&mut self.seen, head)))
    }

    fn is_whole(&self) -> bool {
        self.ring.is_whole()
    }

    fn install(&mut self, slot: u32, file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        self.ring.install(slot, file)
    }

    fn socket(
        &mut self,
        slot: u32,
        domain: socket::Domain,
        options: &option::Values,
    ) -> Result<(), kernel::Error> {
        self.ring.socket(slot, domain, options)
    }

    fn provide(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error> {
        self.ring.provide(group, count)
    }
}

// SAFETY: it opens a ring and returns that ring's queues
unsafe impl<W: Wait> ring::raw::Open<Polled<W>> for Thread {
    fn plan(&self) -> &ring::Plan {
        &self.plan
    }

    fn open(&self) -> Result<(Polled<W>, ring::raw::Queues), ring::Refuse> {
        use linux_raw_sys::io_uring::IORING_SETUP_SQ_AFF;
        let cpu = u64::from(self.cpu) as u32;
        Polled::make(&self.plan, [IORING_SETUP_SQ_AFF, cpu, self.idle.get()])
    }
}

impl<W> Drop for Polled<W> {
    fn drop(&mut self) {
        use std::{io::Read as _, mem::take};
        // SAFETY: the engine is not used again, and `ManuallyDrop` never drops it
        unsafe { self.ring.close() };
        // EOF comes when every request is over and the thread has ended
        while self.end.read(&mut [0]).is_err() {}
        drop(take(&mut self.ring.memory));
    }
}
