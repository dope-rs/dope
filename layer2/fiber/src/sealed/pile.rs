use std::{cell, mem};

/// a thread-local list that is nearly always empty, checked by one flag
pub(crate) struct Pile<T> {
    is_some: cell::Cell<bool>,
    /// no destructor, so the thread-local needs no registration
    pub(crate) all: cell::RefCell<mem::ManuallyDrop<Vec<T>>>,
}

impl<T> Pile<T> {
    pub(crate) const fn new() -> Self {
        Self {
            is_some: cell::Cell::new(false),
            all: cell::RefCell::new(mem::ManuallyDrop::new(Vec::new())),
        }
    }

    pub(crate) const fn is_empty(&self) -> bool {
        !self.is_some.get()
    }

    pub(crate) fn push(&self, item: T) {
        self.all.borrow_mut().push(item);
        self.is_some.set(true);
    }

    pub(crate) fn clear(&self) {
        self.all.borrow_mut().clear();
        self.is_some.set(false);
    }
}
