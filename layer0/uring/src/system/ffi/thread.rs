use dope_sys::{
    Errno, kernel,
    thread::{Thread, affinity},
};
use o3::depot::array;

use crate::{Backend, system};

impl Thread for Backend {
    type Timer = system::ffi::Timer;
    type Receiver = system::ffi::Receiver;
    type Cpus = system::ffi::Cpus;

    fn current() -> Result<Self::Cpus, affinity::Error> {
        use crate::system::ffi::{ACTIVE, Cpus, Mask, WORDS};

        let mut mask: Mask = [0; WORDS];
        unsafe {
            let result = libc::sched_getaffinity(0, size_of::<Mask>(), mask.as_mut_ptr().cast());
            kernel::raw::Status::new(result).try_zero::<Backend, Errno>()
        }
        .map_err(affinity::Error::Current)?;
        let active = array::Len::<WORDS>::exact::<ACTIVE>().prefix(&mask);
        let count = active.iter().map(|word| word.count_ones()).sum::<u32>();
        Ok(Cpus {
            mask,
            first: array::Index::at::<0>(),
            last: array::Index::at::<{ ACTIVE - 1 }>(),
            remaining: count as u16,
        })
    }

    fn bind(cpu: affinity::raw::Cpu) -> Result<(), affinity::Error> {
        use crate::system::ffi::{ACTIVE, Mask, WIDTH, WORDS};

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
