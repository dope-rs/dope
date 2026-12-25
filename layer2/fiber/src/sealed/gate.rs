use dope_manifold::worker;
use std::{cell, marker};

thread_local! {
    static TAKEN: cell::Cell<bool> = const { cell::Cell::new(false) };
}

pub struct Lease(marker::PhantomData<*mut ()>);

impl Lease {
    pub fn take() -> Option<Self> {
        if TAKEN.replace(true) {
            None
        } else {
            Some(Self(marker::PhantomData))
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        TAKEN.set(false);
    }
}

pub struct Gate<'d> {
    pub(crate) key: Key,
    brand: marker::PhantomData<*mut &'d ()>,
}

pub trait Gated<'d>: worker::Host {
    fn gate(&mut self) -> &mut Gate<'d>;
}

pub(crate) struct Key(());

pub(crate) struct Shared<'d, T>(cell::UnsafeCell<(T, marker::PhantomData<*mut &'d ()>)>);

impl<'d> Gate<'d> {
    pub fn open(_: &'d mut Lease) -> Self {
        Self {
            key: Key(()),
            brand: marker::PhantomData,
        }
    }

    pub(crate) const fn bind<T>(&self, item: T) -> Shared<'d, T> {
        Shared(cell::UnsafeCell::new((item, self.brand)))
    }

    pub(crate) fn edit<'a, T>(&'a mut self, item: &'a Shared<'d, T>) -> &'a mut T {
        item.get_mut(&mut self.key)
    }
}

impl<'d, T> Shared<'d, T> {
    fn get_mut<'x>(&'x self, _: &'x mut Key) -> &'x mut T {
        // SAFETY: one gate on this thread for the life of every item and its only key borrowed for this loan
        unsafe { &mut (*self.0.get()).0 }
    }

    pub(crate) fn reach<'x>(
        &'x self,
        key: &'x mut Key,
        wake: dope::wake::Wake<'_>,
    ) -> (&'x mut T, dope::wake::Wake<'d>) {
        // SAFETY: same `'d` for the item and for the one gate whose turn took this wake
        let wake = unsafe {
            use std::mem::transmute;
            transmute::<dope::wake::Wake<'_>, dope::wake::Wake<'d>>(wake)
        };
        (self.get_mut(key), wake)
    }
}
