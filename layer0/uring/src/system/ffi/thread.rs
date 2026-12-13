use dope_sys::{
    Errno, kernel,
    thread::{Thread, affinity},
};
use linux_raw_sys::general;
use o3::depot::{self, array};

use crate::{Backend, system};

type Word = general::__kernel_ulong_t;
const WIDTH: usize = Word::BITS as usize;
const WORDS: usize = size_of::<libc::cpu_set_t>() / size_of::<Word>();
const ACTIVE: usize = libc::CPU_SETSIZE as usize / WIDTH;
type Mask = [Word; WORDS];

const _: () = {
    assert!(size_of::<Mask>() == size_of::<libc::cpu_set_t>());
    assert!(align_of::<Mask>() == align_of::<libc::cpu_set_t>());
    assert!(ACTIVE * WIDTH == libc::CPU_SETSIZE as usize);
    assert!(ACTIVE * WIDTH <= u16::MAX as usize);
};

impl Thread for Backend {
    type Timer = system::ffi::Timer;
    type Receiver = system::ffi::Receiver;
    type Cpus = affinity::Cpus<WORDS>;

    fn current() -> Result<Self::Cpus, affinity::Error> {
        let mut mask: Mask = [0; WORDS];
        let observed = unsafe {
            let result = libc::sched_getaffinity(0, size_of::<Mask>(), mask.as_mut_ptr().cast());
            kernel::raw::Status::new(result)
                .try_zero::<Backend, Errno>()
                .map_err(affinity::Error::Current)?;
            depot::raw::Proof::initialized(mask)
        };
        Ok(Self::Cpus::new::<{ ACTIVE - 1 }>(observed))
    }

    fn bind(cpu: affinity::Cpu) -> Result<(), affinity::Error> {
        let raw = usize::from(cpu.raw());
        let index =
            array::Index::<ACTIVE>::new(raw / WIDTH).ok_or(affinity::Error::BindingRange {
                cpu,
                maximum: libc::CPU_SETSIZE as u16 - 1,
            })?;
        let mut mask: Mask = [0; WORDS];
        *index.widen().get_mut(&mut mask) = 1 << (raw % WIDTH);
        unsafe {
            let result = libc::sched_setaffinity(0, size_of::<Mask>(), mask.as_ptr().cast());
            kernel::raw::Status::new(result).try_zero::<Backend, Errno>()
        }
        .map_err(|fault| affinity::Error::Bind { cpu, fault })
    }
}
