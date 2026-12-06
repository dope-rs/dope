use std::mem::MaybeUninit;

use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    io::socket::{self, msg},
};
use o3::{buffer::resident, mem::slot};

use crate::network::datagram::{Flight, send};

pub(in crate::network::datagram) struct Message<'d> {
    pub(in crate::network::datagram) charge: Option<resident::Charge<'d>>,
    pub(in crate::network::datagram) addr: socket::Inet,
    pub(in crate::network::datagram) iovs: MaybeUninit<[Iovec; 1]>,
    pub(in crate::network::datagram) msg: MaybeUninit<Header>,
}

pub(in crate::network::datagram) fn fill_message<'a, B: AsRef<[u8]>, M: send::Mode>(
    (payload, (control, message)): &'a mut Flight<'_, B, M>,
) -> msg::Message<'a> {
    let mut builder = msg::Builder::new(&mut message.msg);
    builder.name(&message.addr);
    M::attach(control, builder).finish(&mut message.iovs, &payload.value)
}

pub(in crate::network::datagram) fn retire<'slot, B, M: send::Mode>(
    owner: slot::Occupied<'slot, Flight<'_, B, M>>,
    live: &mut u32,
    outcome: send::Outcome,
) -> (send::Outcome, slot::Occupied<'slot, send::Payload<B>>) {
    let (payload, native) = owner.split();
    let (control, message) = native.split();
    let outcome = match outcome {
        send::Outcome::Failed(error) => M::failed(control.into_inner(), error),
        outcome => {
            drop(control);
            outcome
        }
    };
    *live -= 1;
    drop(message);
    (outcome, payload)
}
