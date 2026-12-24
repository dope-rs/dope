use dope::queue;

pub enum Rx {
    Idle(queue::Next),
    /// queued, submitted at the end of the pass
    Soon(queue::Next),
    Away(queue::Flight<queue::Pick>),
    Ended,
}

impl Rx {
    /// the receive has ended, the next may be queued
    pub(crate) fn idle<F: queue::Size>(&mut self, came: &queue::Came<'_, F>) {
        if let Some(next) = came.next() {
            *self = Self::Idle(next);
        }
    }

    /// it found no window: the next one is given with a window
    pub(crate) fn dries(&mut self) {
        self.armed();
        *self = Self::Soon(queue::Next::Now);
    }

    pub(crate) fn armed(&self) {
        if !matches!(self, Self::Away(_)) {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("unarmed receive"))
        }
    }
}
