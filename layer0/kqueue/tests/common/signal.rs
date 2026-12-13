use std::io;

use o3::base::marker::ThreadBound;

const ALARM: libc::sigset_t = 1 << (libc::SIGALRM - 1);
const DEFAULT: libc::sigaction = libc::sigaction {
    sa_sigaction: libc::SIG_DFL,
    sa_mask: 0,
    sa_flags: 0,
};

extern "C" fn caught(_: libc::c_int) {}

fn install(signal: libc::c_int, action: &libc::sigaction) -> libc::sigaction {
    let mut prior = DEFAULT;
    assert_eq!(
        unsafe { libc::sigaction(signal, action, &mut prior) },
        0,
        "{}",
        io::Error::last_os_error()
    );
    prior
}

fn mask(how: libc::c_int, set: libc::sigset_t) -> libc::sigset_t {
    let mut old = 0;
    assert_eq!(unsafe { libc::pthread_sigmask(how, &set, &mut old) }, 0);
    old
}

const fn timer(micros: libc::suseconds_t) -> libc::itimerval {
    let tick = libc::timeval {
        tv_sec: 0,
        tv_usec: micros,
    };
    libc::itimerval {
        it_interval: tick,
        it_value: tick,
    }
}

fn schedule(value: &libc::itimerval) -> libc::itimerval {
    let mut old = timer(0);
    assert_eq!(
        unsafe { libc::setitimer(libc::ITIMER_REAL, value, &mut old) },
        0,
        "{}",
        io::Error::last_os_error()
    );
    old
}

pub struct Signals {
    action: libc::sigaction,
    mask: libc::sigset_t,
    timer: libc::itimerval,
    _thread: ThreadBound,
}

impl Signals {
    pub fn default_pipe() {
        install(libc::SIGPIPE, &DEFAULT);
    }

    pub fn interrupt() -> Self {
        let action = libc::sigaction {
            sa_sigaction: caught as *const () as libc::sighandler_t,
            sa_mask: ALARM,
            sa_flags: 0,
        };
        Self {
            action: install(libc::SIGALRM, &action),
            mask: mask(libc::SIG_UNBLOCK, ALARM),
            timer: schedule(&timer(20_000)),
            _thread: ThreadBound::NEW,
        }
    }

    pub fn restore(self) {
        mask(libc::SIG_BLOCK, ALARM);
        schedule(&timer(0));
        let mut pending = 0;
        assert_eq!(
            unsafe { libc::sigpending(&mut pending) },
            0,
            "{}",
            io::Error::last_os_error()
        );
        if pending & ALARM != 0 {
            let mut signal = 0;
            assert_eq!(unsafe { libc::sigwait(&ALARM, &mut signal) }, 0);
            assert_eq!(signal, libc::SIGALRM);
        }
        install(libc::SIGALRM, &self.action);
        mask(libc::SIG_SETMASK, self.mask);
        if self.timer.it_value.tv_sec != 0 || self.timer.it_value.tv_usec != 0 {
            schedule(&self.timer);
        }
    }
}
