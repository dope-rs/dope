use std::{cell::Cell, marker, ptr::NonNull, rc::Rc};

use dope_core::driver::storage;
use dope_manifold::{app::creation, client::attempt::queue::mailbox};
use dope_net::tcp::Tcp;
use dope_test::alloc::Tracker;
use o3::depot::capacity;

pub struct Failing<'a> {
    pub capacity: capacity::Count,
    pub borrowed: &'a Cell<usize>,
    pub local: Rc<()>,
}

pub struct Failure<'a> {
    pub cause: creation::Error,
    pub borrowed: &'a Cell<usize>,
    pub local: Rc<()>,
}

impl storage::Plan for Failing<'_> {
    type Output<'p, 'd>
        = (
        mailbox::Domain<'d, Tcp, (), ()>,
        mailbox::Domain<'d, Tcp, (), ()>,
    )
    where
        Self: 'd,
        'd: 'p;
}

pub struct Pinned<'a> {
    address: Cell<Option<NonNull<Self>>>,
    dropped: &'a Cell<Option<bool>>,
    polls: Cell<u8>,
    _pin: marker::PhantomPinned,
}

impl<'a> Pinned<'a> {
    pub fn new(dropped: &'a Cell<Option<bool>>) -> Self {
        Self {
            address: Cell::new(None),
            dropped,
            polls: Cell::new(0),
            _pin: marker::PhantomPinned,
        }
    }

    pub fn record(&self) -> &Cell<u8> {
        self.address.set(Some(NonNull::from(self)));
        &self.polls
    }
}

impl Drop for Pinned<'_> {
    fn drop(&mut self) {
        let actual = NonNull::from(&mut *self);
        self.dropped.set(Some(self.address.get() == Some(actual)));
    }
}

impl<'a> storage::Create for Failing<'a> {
    type Error = Failure<'a>;

    fn try_build<'p, 'd>(
        self,
        _: storage::Context<'_, 'd>,
    ) -> Result<Self::Output<'p, 'd>, Self::Error>
    where
        Self: 'd,
        'd: 'p,
    {
        let Self {
            capacity,
            borrowed,
            local,
        } = self;
        let result = mailbox::Domain::try_new(capacity).and_then(|first| {
            Tracker::fail_after(0, || mailbox::Domain::try_new(capacity))
                .map(|second| (first, second))
        });
        result.map_err(|cause| Failure {
            cause,
            borrowed,
            local,
        })
    }
}
