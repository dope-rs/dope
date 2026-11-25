//! Terminal slot state and its owned failure capability.

use crate::reply::{Failed, retain::grant::payload};

pub enum End<E> {
    Open,
    Complete,
    Failed(Failed<E>),
    Draining,
    DrainingFailed(Failed<E>),
    Drained,
}

impl<E> End<E> {
    pub(in crate::reply) unsafe fn take_failed<const DRAINING: bool>(
        end: *mut Self,
        failure: *mut Failed<E>,
    ) -> Failed<E> {
        let value = unsafe { std::ptr::read(failure) };
        unsafe {
            std::ptr::write(
                end,
                if DRAINING { Self::Draining } else { Self::Complete },
            );
        }
        value
    }
    pub(in crate::reply) fn take_failure(&mut self) -> Option<Failed<E>> {
        let end = std::ptr::from_mut(self);
        match unsafe { &mut *end } {
            Self::Failed(failure) => {
                Some(unsafe { Self::take_failed::<false>(end, std::ptr::from_mut(failure)) })
            }
            Self::DrainingFailed(failure) => {
                Some(unsafe { Self::take_failed::<true>(end, std::ptr::from_mut(failure)) })
            }
            _ => None,
        }
    }
}

impl<E> End<E> {
    /// # Safety
    /// This is the selected Open end; value owns this same admitted amount.
    pub unsafe fn fail(&mut self, value: E, amount: payload::Failure) {
        *self = Self::Failed(Failed { value, amount });
    }

    /// # Safety
    /// This is the selected Open end; conversion creates a zero-resource failure.
    pub unsafe fn fail_zero<'cause, C>(&mut self, cause: &'cause C)
    where
        E: From<&'cause C>,
    {
        unsafe { self.fail(E::from(cause), payload::Failure::empty()) };
    }
}

const _: [(); std::mem::size_of::<End<()>>()] = [(); 3 * std::mem::size_of::<usize>()];
const _: [(); std::mem::size_of::<End<u64>>()] = [(); 4 * std::mem::size_of::<usize>()];
