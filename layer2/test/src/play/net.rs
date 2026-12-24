use crate::play;
use dope_sys::ring;
use std::{
    cell,
    os::fd::{self, AsRawFd as _},
    rc,
};

/// call `Net::new()` before mounting an `Engine` to put the test's peer in this thread's `NEXT` slot
#[derive(Clone)]
pub struct Net(pub(super) rc::Rc<cell::RefCell<play::State>>);

impl Default for Net {
    fn default() -> Self {
        Self::new()
    }
}

impl Net {
    pub fn new() -> Self {
        use crate::play::NEXT;
        let net = Self(rc::Rc::default());
        NEXT.set(Some(net.clone()));
        net
    }

    /// one slot and its peer
    pub const fn at(&self, slot: u32) -> play::Slot<'_> {
        play::Slot::new(self, slot)
    }

    /// one slot of a datagram socket
    pub const fn mail(&self, slot: u32) -> play::Mail<'_> {
        play::Mail::new(self, slot)
    }

    pub fn file(&self, file: fd::BorrowedFd<'_>, value: i32) -> ring::raw::Entry {
        let mut state = self.0.borrow_mut();
        let kinds = [play::What::Write, play::What::Read];
        let f = state.remove(file.as_raw_fd().cast_unsigned(), &kinds);
        let entry = f.entry();
        assert!(value < 0 || value as u32 <= entry.length);
        state.land(f, value, 0);
        entry
    }

    pub fn log(&self) -> Vec<play::What> {
        self.0.borrow().log.entries.clone()
    }

    /// requests and receive results of all slots in order, recorded from the first call on
    pub fn seen(&self) -> Vec<(u32, play::Seen)> {
        let prior = self.0.borrow_mut().log.seen.replace(Vec::new());
        prior.unwrap_or_default()
    }

    pub fn watch(&self) {
        use crate::play::trace::Trace;
        self.0.borrow_mut().log.trace = Some(Trace::default());
    }

    pub fn trace(&self) -> Vec<String> {
        self.0
            .borrow_mut()
            .log
            .trace
            .as_mut()
            .expect("watched")
            .take()
    }

    /// list distinct operations with their flags, priorities and options since watch
    pub fn ways(&self) -> Vec<String> {
        self.0.borrow().log.trace.as_ref().expect("watched").ways()
    }

    pub fn count(&self) -> usize {
        self.0.borrow().flying.len()
    }

    /// a return that belongs to no request
    pub fn stray(&self, word: u64) {
        use dope_sys::ring::raw::Return;
        self.0.borrow_mut().ready.push_back(Return {
            word,
            value: 0,
            flags: 0,
        });
    }

    /// leave shutdowns pending for `done` and let the test answer operations marked by shutdown or reset
    pub fn late(&self) {
        self.0.borrow_mut().order.late = true;
    }

    /// on each enter, rotate ready answers left by `turn / 2`, then reverse them if `turn` is odd
    pub fn turn(&self, turn: usize) {
        self.0.borrow_mut().order.turn = turn;
    }

    /// whether completions wait for the next enter
    pub fn is_told(&self) -> bool {
        !self.0.borrow().ready.is_empty()
    }

    /// limits the entries one enter takes
    pub fn take(&self, most: Option<u32>) {
        self.0.borrow_mut().order.most = most;
    }

    /// reports held back entries as taken, like a polled ring
    pub fn blind(&self) {
        self.0.borrow_mut().order.blind = true;
    }
}
