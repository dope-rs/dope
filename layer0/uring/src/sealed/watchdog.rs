use dope_sys::{kernel, time};
use o3::proof::range;

/// the kernel sends SIGKILL to the process if this timer expires before refresh or disarm
pub struct Watchdog {
    timer: libc::timer_t,
    value: time::Timespec,
}

impl Watchdog {
    pub fn new(deadline: range::Tenure) -> Result<Self, time::Watchdog> {
        use std::time::Duration;
        let value = match time::Timespec::try_from(Duration::from(deadline)) {
            Ok(value) => value,
            Err(_span) => return Err(time::Watchdog::Range { deadline }),
        };
        // SAFETY: initialized process-directed SIGKILL event with identifier output on success
        let timer = unsafe {
            use libc::{CLOCK_MONOTONIC, SIGEV_SIGNAL, SIGKILL, sigevent, timer_create};
            use std::mem::{MaybeUninit, zeroed};
            let mut event = zeroed::<sigevent>();
            event.sigev_notify = SIGEV_SIGNAL;
            event.sigev_signo = SIGKILL;
            let mut id = MaybeUninit::uninit();
            let result = timer_create(CLOCK_MONOTONIC, &mut event, id.as_mut_ptr());
            kernel::raw::Native::zero(result).map_err(time::Watchdog::Create)?;
            id.assume_init()
        };
        let timer = Self { timer, value };
        timer.set(timer.value).map_err(time::Watchdog::Arm)?;
        Ok(timer)
    }

    pub fn refresh(&self) {
        self.must(self.value);
    }

    pub fn disarm(&self) {
        self.must(time::Timespec::ZERO);
    }

    fn must(&self, value: time::Timespec) {
        if let Err(cause) = self.set(value) {
            kernel::raw::Native::invalid(format_args!("timer {cause}"));
        }
    }

    fn set(&self, value: time::Timespec) -> Result<(), kernel::Error> {
        use libc::itimerspec;
        let setting = itimerspec {
            it_interval: time::Timespec::ZERO.into(),
            it_value: value.into(),
        };
        // SAFETY: live timer identifier and initialized setting held by this owner
        unsafe {
            use libc::timer_settime;
            use std::ptr::null_mut;
            kernel::raw::Native::zero(timer_settime(self.timer, 0, &setting, null_mut()))
        }
    }
}

impl Drop for Watchdog {
    fn drop(&mut self) {
        // SAFETY: exclusive ownership of one live identifier
        unsafe {
            use libc::timer_delete;
            kernel::raw::Native::must(timer_delete(self.timer));
        }
    }
}

const _: () = {
    use libc::timespec;
    use std::mem;
    assert!(
        mem::size_of::<Watchdog>() == mem::size_of::<libc::timer_t>() + mem::size_of::<timespec>()
    );
    assert!(
        mem::size_of::<Result<Watchdog, time::Watchdog>>()
            == mem::size_of::<Watchdog>() + mem::size_of::<usize>()
    );
};
