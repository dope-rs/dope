use std::{mem, ptr};

use dope_sys::{Errno, kernel, thread::timer};
use libc::time_t;
use o3::base::time::Positive;

use crate::Backend;

pub struct Timer {
    timer: libc::timer_t,
    value: libc::timespec,
}

impl dope_sys::Timer for Timer {
    fn try_new(deadline: Positive) -> Result<Self, timer::Error> {
        let duration = deadline.get();
        let Ok(tv_sec) = time_t::try_from(duration.as_secs()) else {
            return Err(timer::Error::Range { deadline });
        };
        let value = libc::timespec {
            tv_sec,
            tv_nsec: duration.subsec_nanos().into(),
        };
        // SAFETY: the zeroed event is initialized for process-directed SIGKILL.
        // timer_create returns zero after writing the identifier, or -1 with errno.
        let timer = unsafe {
            let mut event = mem::zeroed::<libc::sigevent>();
            event.sigev_notify = libc::SIGEV_SIGNAL;
            event.sigev_signo = libc::SIGKILL;
            let mut id = mem::MaybeUninit::uninit();
            let result = libc::timer_create(libc::CLOCK_MONOTONIC, &mut event, id.as_mut_ptr());
            kernel::raw::Status::new(result)
                .try_zero::<Backend, Errno>()
                .map_err(timer::Error::Create)?;
            id.assume_init()
        };
        let timer = Self { timer, value };
        timer.try_set(value).map_err(timer::Error::Arm)?;
        Ok(timer)
    }

    fn try_refresh(&self) -> Result<(), Errno> {
        self.try_set(self.value)
    }

    fn try_disarm(&self) -> Result<(), Errno> {
        self.try_set(Self::ZERO)
    }
}

impl Timer {
    const ZERO: libc::timespec = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };

    fn try_set(&self, value: libc::timespec) -> Result<(), Errno> {
        let setting = libc::itimerspec {
            it_interval: Self::ZERO,
            it_value: value,
        };
        // SAFETY: this owner retains the live identifier and initialized setting;
        // timer_settime returns zero or -1 with errno.
        unsafe {
            kernel::raw::Status::new(libc::timer_settime(
                self.timer,
                0,
                &setting,
                ptr::null_mut(),
            ))
            .try_zero::<Backend, Errno>()
        }
    }
}

impl Drop for Timer {
    /// `EINVAL` requires an identifier this owner never replaced or deleted.
    fn drop(&mut self) {
        // SAFETY: self exclusively owns one live identifier and timer_delete
        // returns zero or -1 with errno.
        if let Err(cause) = unsafe {
            kernel::raw::Status::new(libc::timer_delete(self.timer)).try_zero::<Backend, Errno>()
        } {
            kernel::Fatal::TimerDelete(cause).terminate();
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Timer>()
            == mem::size_of::<libc::timer_t>() + mem::size_of::<libc::timespec>()
    );
    assert!(
        mem::size_of::<Result<Timer, timer::Error>>()
            == mem::size_of::<Timer>() + mem::size_of::<usize>()
    );
};
