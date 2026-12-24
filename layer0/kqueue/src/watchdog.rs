use dope_sys::time;
use o3::proof::range;

/// macOS has no SIGKILL timer, so `new` returns `Platform`
#[non_exhaustive]
pub enum Watchdog {}

impl Watchdog {
    pub fn new(deadline: range::Tenure) -> Result<Self, time::Watchdog> {
        Err(time::Watchdog::Platform { deadline })
    }

    pub fn refresh(&self) {
        match *self {}
    }

    pub fn disarm(&self) {
        match *self {}
    }
}
