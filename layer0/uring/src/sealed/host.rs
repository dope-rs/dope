use crate::sealed;
use dope_sys::{
    kernel,
    socket::{self, addr, option},
    thread::{self, affinity},
};
use std::{num, os};

/// the calls that differ between systems, on Linux
pub enum Host {}

impl Host {
    pub const fn abandon(_: os::fd::BorrowedFd<'_>) {}

    /// a CPU by its number; ask before binding this thread
    #[inline]
    pub fn cpu(number: u16) -> Result<affinity::Cpu, sealed::absent::Absent> {
        use dope_sys::thread::Thread as _;
        let absent = sealed::absent::Absent(number);
        let cpus = Self::current().map_err(|_unread| absent)?;
        cpus.lookup(number).map_err(|_other| absent)
    }
}

impl dope_sys::fd::Offer for Host {
    fn offer(output: dope_sys::fd::Output, input: &[u8]) -> Result<usize, kernel::Error> {
        use libc::iovec;
        let part = iovec {
            iov_base: input.as_ptr().cast_mut().cast(),
            iov_len: input.len(),
        };
        // SAFETY: one iovec over borrowed bytes, and errno is read right after the call
        let done = unsafe {
            use libc::{RWF_NOWAIT, pwritev2};
            use std::os::fd::RawFd;
            let raw = pwritev2(output as RawFd, &part, 1, -1, RWF_NOWAIT);
            usize::try_from(raw).map_err(|_minus| kernel::raw::Native::last())
        };
        done.or_else(|cause| match cause {
            kernel::Error::EAGAIN | kernel::Error::EINTR => Ok(0),
            kernel::Error::EOPNOTSUPP => output.offer(input),
            _ => Err(cause),
        })
    }
}

/// which buffers of a socket keep their size: 1 what it sends, 2 what it receives
const SO_BUF_LOCK: libc::c_int = 72;

impl option::Source for Host {
    const IDLE: libc::c_int = libc::TCP_KEEPIDLE;
    const UNSENT: libc::c_int = libc::TCP_NOTSENT_LOWAT;

    /// a locked receive buffer would take the window scale away, so that lock goes again
    fn bound(
        file: os::fd::BorrowedFd<'_>,
        [come, gone]: [libc::c_int; 2],
    ) -> Result<(), kernel::Error> {
        use libc::{SO_RCVBUF, SO_SNDBUF};
        for (name, value) in [(SO_RCVBUF, come), (SO_BUF_LOCK, 0), (SO_SNDBUF, gone)] {
            option::Kind::set(file, libc::SOL_SOCKET, name, &[value])?;
        }
        Ok(())
    }

    fn df(file: os::fd::BorrowedFd<'_>, ipv6: bool) -> Result<(), kernel::Error> {
        use libc::{IP_MTU_DISCOVER, IP_PMTUDISC_DO, IPPROTO_IP};
        let mode = [IP_PMTUDISC_DO];
        option::Kind::set(file, IPPROTO_IP, IP_MTU_DISCOVER, &mode)?;
        if ipv6 {
            use libc::{IPPROTO_IPV6, IPV6_MTU_DISCOVER};
            option::Kind::set(file, IPPROTO_IPV6, IPV6_MTU_DISCOVER, &mode)?;
        }
        Ok(())
    }
}

impl addr::Source for Host {
    const NUL: bool = false;
}

impl socket::Prepare for Host {
    const SPREADS: bool = true;
    const NESTS: bool = false;
    const STEERS: bool = true;

    fn open(domain: socket::Domain, kind: socket::Kind) -> Result<os::fd::OwnedFd, socket::Create> {
        use libc::SOCK_CLOEXEC;
        let file = domain
            .open(kind.raw() | SOCK_CLOEXEC, 0)
            .map_err(socket::Create::Socket)?;
        if kind == socket::Kind::Stream {
            use std::os::fd::AsFd;
            option::Kind::inline(file.as_fd()).map_err(socket::Create::Inline)?;
        }
        Ok(file)
    }

    fn steer(
        file: os::fd::BorrowedFd<'_>,
        count: num::NonZeroU16,
        ahead: u8,
    ) -> Result<(), kernel::Error> {
        use libc::{
            BPF_A, BPF_ABS, BPF_ALU, BPF_B, BPF_IMM, BPF_IND, BPF_JA, BPF_JMP, BPF_JSET, BPF_LD,
            BPF_LDX, BPF_MOD, BPF_RET, BPF_W, sock_filter, sock_fprog,
        };
        let step = |code: u32, k: u32| sock_filter {
            code: code as u16,
            jt: 0,
            jf: 0,
            k,
        };
        let test = |bit, jt| sock_filter {
            jt,
            ..step(BPF_JMP | BPF_JSET, bit)
        };
        let mut code = [
            step(BPF_LD | BPF_B | BPF_ABS, 0),
            test(0x40, 1),
            step(BPF_LDX | BPF_IMM, ahead.into()),
            step(BPF_LD | BPF_B | BPF_IND, 0),
            test(0x80, 2),
            step(BPF_LD | BPF_W | BPF_IND, 1),
            step(BPF_JMP | BPF_JA, 1),
            step(BPF_LD | BPF_W | BPF_IND, 6),
            step(BPF_ALU | BPF_MOD, count.get().into()),
            step(BPF_RET | BPF_A, 0),
        ];
        let program = sock_fprog {
            len: code.len() as u16,
            filter: code.as_mut_ptr(),
        };
        // SAFETY: a program and its record, both live through the call
        unsafe {
            use libc::{SO_ATTACH_REUSEPORT_CBPF, setsockopt, socklen_t};
            use std::os::fd::AsRawFd as _;
            kernel::raw::Native::zero(setsockopt(
                file.as_raw_fd(),
                libc::SOL_SOCKET,
                SO_ATTACH_REUSEPORT_CBPF,
                (&raw const program).cast(),
                size_of_val(&program) as socklen_t,
            ))
        }
    }
}

const WIDTH: usize = {
    use libc::c_ulong;
    c_ulong::BITS as usize
};
const ACTIVE: usize = libc::CPU_SETSIZE as usize / WIDTH;

const _: () = {
    use libc::cpu_set_t;
    assert!(size_of::<affinity::Mask>() == size_of::<cpu_set_t>());
    assert!(align_of::<affinity::Mask>() == align_of::<cpu_set_t>());
    assert!(ACTIVE * WIDTH == libc::CPU_SETSIZE as usize);
};

impl thread::Thread for Host {
    type Cpus = affinity::Cpus<ACTIVE>;

    fn current() -> Result<Self::Cpus, affinity::Error> {
        let mut mask = affinity::Mask::EMPTY;
        // SAFETY: zeroed native mask with matching size and alignment
        unsafe {
            use libc::sched_getaffinity;
            use std::ptr::from_mut;
            let result =
                sched_getaffinity(0, size_of::<affinity::Mask>(), from_mut(&mut mask).cast());
            kernel::raw::Native::zero(result).map_err(affinity::Error::Current)?;
        }
        Ok(Self::Cpus::new(mask))
    }

    fn bind(cpu: affinity::Cpu) -> Result<(), affinity::Error> {
        let mask = affinity::Mask::single(cpu);
        // SAFETY: one observed processor in the matching native mask
        let status = unsafe {
            use libc::sched_setaffinity;
            use std::ptr::from_ref;
            let result = sched_setaffinity(0, size_of::<affinity::Mask>(), from_ref(&mask).cast());
            kernel::raw::Native::zero(result)
        };
        match status {
            Ok(()) => Ok(()),
            Err(fault) => Err(affinity::Error::Bind { cpu, fault }),
        }
    }

    fn is_alone() -> bool {
        use std::fs::read_dir;
        let mut threads = read_dir("/proc/self/task").into_iter().flatten();
        threads.next().is_some() && threads.next().is_none()
    }
}
