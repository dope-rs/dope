use std::mem;

use dope_sys::kernel;
use dope_uring::{Backend, reactor::cq::outcome::Outcome};

use crate::common::cleanup::Host;
use dope_uring::driver::token::Encoded;

type Returned = <Backend as kernel::Source>::Returned;

pub trait Word {
    type Native;

    fn native(self) -> Self::Native;
}

impl Word for i32 {
    type Native = Outcome;

    fn native(self) -> Outcome {
        // SAFETY: the native result is transparent over i32 and admits every kernel word.
        unsafe { mem::transmute(self) }
    }
}

impl Word for u64 {
    type Native = Encoded<Host>;

    fn native(self) -> Self::Native {
        // SAFETY: the native token is transparent over u64 and admits every kernel word.
        unsafe { mem::transmute(self) }
    }
}

pub trait Rejected {
    fn word(self) -> i32;
}

impl Rejected for Returned {
    fn word(self) -> i32 {
        // SAFETY: Returned preserves the transparent native result without changing its bits.
        unsafe { mem::transmute(self) }
    }
}
