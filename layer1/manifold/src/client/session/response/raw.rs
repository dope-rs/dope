use std::{
    convert::Infallible,
    mem::{self, MaybeUninit},
    ptr, task,
};

#[repr(u8)]
pub enum Pending<P> {
    Idle(MaybeUninit<P>) = 0,
    InputReady = 1,
    InputBlocked = 2,
    Ready(P) = 3,
    Blocked(P) = 4,
}

impl<P> Default for Pending<P> {
    fn default() -> Self {
        Self::Idle(MaybeUninit::uninit())
    }
}

const _: () = {
    assert!(mem::size_of::<Pending<Infallible>>() == 1);
    assert!(mem::size_of::<Pending<()>>() == 1);
};

impl<P> Pending<P> {
    pub fn ready(&mut self, value: P) -> Ready<'_, P> {
        *self = Self::Ready(value);
        Ready { pending: self }
    }

    pub(in crate::client) fn poll_resume(&mut self) -> task::Poll<Option<Ready<'_, P>>> {
        match self {
            Self::Ready(_) => return task::Poll::Ready(Some(Ready { pending: self })),
            Self::InputBlocked | Self::Blocked(_) => return task::Poll::Pending,
            Self::InputReady => *self = Self::default(),
            Self::Idle(_) => {}
        }
        task::Poll::Ready(None)
    }

    pub fn clear(&mut self) -> &mut MaybeUninit<P> {
        *self = Self::Idle(MaybeUninit::uninit());
        // SAFETY: Idle is active. Its repr(u8) payload follows the one-byte
        // tag at P's alignment, and this borrow remains exclusive.
        unsafe {
            &mut *ptr::from_mut(self)
                .cast::<u8>()
                .add(mem::align_of::<P>())
                .cast::<MaybeUninit<P>>()
        }
    }

    pub(in crate::client) fn wake(&mut self) -> task::Poll<()> {
        let tag = match self {
            Self::InputBlocked => 1,
            Self::Blocked(_) => 3,
            _ => return task::Poll::Pending,
        };
        // SAFETY: each readiness pair has identical initialized fields.
        unsafe { ptr::from_mut(self).cast::<u8>().write(tag) };
        task::Poll::Ready(())
    }

    /// # Safety
    /// This Idle field contains a fully initialized P.
    pub unsafe fn assume_block(&mut self) {
        // SAFETY: repr(u8) keeps the tag first; P and MaybeUninit<P>
        // have identical size and alignment at this variant's payload offset.
        unsafe { ptr::from_mut(self).cast::<u8>().write(4) };
    }

    pub fn block(&mut self) {
        match self {
            Self::Ready(_) => {
                // SAFETY: Ready and Blocked hold the same P at the same offset.
                unsafe { ptr::from_mut(self).cast::<u8>().write(4) };
            }
            Self::Blocked(_) | Self::InputBlocked => {}
            Self::Idle(_) | Self::InputReady => *self = Self::InputBlocked,
        }
    }
}

#[repr(transparent)]
pub struct Ready<'a, P> {
    pending: &'a mut Pending<P>,
}

impl<P> Ready<'_, P> {
    pub fn get_mut(&mut self) -> &mut P {
        // SAFETY: construction proves Ready, and this borrow cannot outlive self.
        unsafe {
            &mut *ptr::from_mut(self.pending)
                .cast::<u8>()
                .add(mem::align_of::<P>())
                .cast::<P>()
        }
    }

    pub fn block(self) {
        // SAFETY: Ready and Blocked keep the same initialized P in place.
        unsafe { ptr::from_mut(self.pending).cast::<u8>().write(4) };
    }

    pub fn clear(self) {
        *self.pending = Pending::default();
    }

    pub fn input(self) {
        *self.pending = Pending::InputBlocked;
    }

    /// # Safety
    /// P's owned fields have been consumed; its destructor must not run.
    pub unsafe fn release(self) {
        // SAFETY: the caller has ended P's ownership in this same final slot.
        unsafe { ptr::write(self.pending, Pending::default()) };
    }
}
