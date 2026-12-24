use std::{cell, sync::atomic};

thread_local! {
    static HOME: u8 = const { 0 };
}

/// a value usable only on the first thread that borrows it, in a `Sync` type
pub(crate) struct Homed<T> {
    own: cell::RefCell<T>,
    home: atomic::AtomicUsize,
}

// SAFETY: `lend` is the only way to the value, and admits one living thread
unsafe impl<T: Send> Sync for Homed<T> {}

fn home() -> usize {
    use std::ptr::from_ref;
    HOME.with(|place| from_ref(place).addr())
}

impl<T> Homed<T> {
    pub(crate) fn new(own: T) -> Self {
        Self {
            own: cell::RefCell::new(own),
            home: atomic::AtomicUsize::new(0),
        }
    }

    pub(crate) fn lend(&self) -> Option<cell::RefMut<'_, T>> {
        use std::sync::atomic::Ordering;
        const FREE: Ordering = Ordering::Relaxed;
        let here = home();
        if self.home.load(FREE) != here {
            self.home.compare_exchange(0, here, FREE, FREE).ok()?;
        }
        self.own.try_borrow_mut().ok()
    }
}
