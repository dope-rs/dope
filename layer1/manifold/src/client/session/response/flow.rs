use std::mem::{self, MaybeUninit};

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
    assert!(mem::size_of::<Pending<!>>() == 1);
    assert!(mem::size_of::<Pending<()>>() == 1);
};

mod raw {
    use super::{MaybeUninit, Pending};

    impl<P> Pending<P> {
        pub fn clear(&mut self) -> &mut MaybeUninit<P> {
            *self = Self::Idle(MaybeUninit::uninit());
            // SAFETY: Idle is active. Its repr(u8) payload follows the one-byte
            // tag at P's alignment, and this borrow remains exclusive.
            unsafe {
                &mut *std::ptr::from_mut(self)
                    .cast::<u8>()
                    .add(std::mem::align_of::<P>())
                    .cast::<MaybeUninit<P>>()
            }
        }

        pub(in crate::client) fn wake(&mut self) -> bool {
            let tag = match self {
                Self::InputBlocked => 1,
                Self::Blocked(_) => 3,
                _ => return false,
            };
            // SAFETY: each readiness pair has identical initialized fields.
            unsafe { std::ptr::from_mut(self).cast::<u8>().write(tag) };
            true
        }

        /// # Safety
        /// This Idle field contains a fully initialized P.
        pub unsafe fn assume_blocked(&mut self) {
            // SAFETY: repr(u8) keeps the tag first; P and MaybeUninit<P>
            // have identical size and alignment at this variant's payload offset.
            unsafe { std::ptr::from_mut(self).cast::<u8>().write(4) };
        }

        pub fn block(&mut self) {
            match self {
                Self::Ready(_) => {
                    // SAFETY: Ready and Blocked hold the same P at the same offset.
                    unsafe { std::ptr::from_mut(self).cast::<u8>().write(4) };
                }
                Self::Blocked(_) | Self::InputBlocked => {}
                Self::Idle(_) | Self::InputReady => *self = Self::InputBlocked,
            }
        }
    }
}
