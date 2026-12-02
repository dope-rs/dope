use std::mem::MaybeUninit;

use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    io::socket::{self, msg},
};
use o3::buffer::resident;

use crate::network::datagram::send;

pub(in crate::network::datagram) struct Backing<'d, B, M: send::Mode = send::Plain> {
    pub(in crate::network::datagram) payload: send::Payload<B>,
    pub(in crate::network::datagram) charge: Option<resident::Charge<'d>>,
    pub(in crate::network::datagram) addr: socket::Inet,
    pub(in crate::network::datagram) iovs: MaybeUninit<[Iovec; 1]>,
    pub(in crate::network::datagram) msg: MaybeUninit<Header>,
    pub(in crate::network::datagram) control: M::Flight,
}

impl<B: AsRef<[u8]>, M: send::Mode> Backing<'_, B, M> {
    pub(in crate::network::datagram) fn fill_message(&mut self) -> msg::Message<'_> {
        let Self {
            payload,
            addr,
            iovs,
            msg,
            control,
            ..
        } = self;
        let mut builder = msg::Builder::new(msg);
        builder.name(addr);
        M::attach(control, builder).finish(iovs, &payload.value)
    }
}

mod raw {
    use super::{Backing, send};
    use o3::mem::slot;
    use std::{mem::MaybeUninit, ptr};

    impl<'d, B, M: send::Mode> Backing<'d, B, M> {
        pub(in crate::network::datagram) fn retire<'slot>(
            mut owner: slot::Occupied<'slot, Self>,
            live: &mut u32,
            outcome: send::Outcome,
        ) -> (send::Outcome, slot::Occupied<'slot, send::Payload<B>>) {
            let pointer = ptr::NonNull::from(owner.get_mut());
            let _ = owner.into_uninit();
            // SAFETY: native take returned this same initialized B after release.
            // Its retained-group loan excludes every issuer of this B address.
            unsafe {
                let control = ptr::addr_of!((*pointer.as_ptr()).control).read();
                let outcome = match outcome {
                    send::Outcome::Failed(error) => {
                        if M::is_gso(control) {
                            send::Outcome::GsoFailed(error)
                        } else {
                            send::Outcome::Failed(error)
                        }
                    }
                    outcome => {
                        drop(control);
                        outcome
                    }
                };
                *live -= 1;
                drop(ptr::addr_of!((*pointer.as_ptr()).charge).read());
                let payload = ptr::addr_of_mut!((*pointer.as_ptr()).payload)
                    .cast::<MaybeUninit<send::Payload<B>>>();
                (outcome, slot::raw::Vacant::new(&mut *payload).assume_init())
            }
        }
    }
}
