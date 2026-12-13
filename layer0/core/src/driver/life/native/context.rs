use dope_sys::{
    engine::admit,
    io::request,
    table::{token, token::host},
};
use o3::depot::arena::flight::Wire;

use crate::{
    driver::{
        retained::flight,
        route,
        route::{indices, kind},
    },
    io::fd::{Returned, domain::retire, handles},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Context;

impl admit::Context for Context {
    type Native = crate::Backend;
    type Inputs = Self;
    type Key = crate::Token;
}

impl request::Context for Context {
    type Target = handles::PhysicalSlot;
    type Outbound = handles::OutboundSlot;
    type Datagram<'d> = handles::Datagram<'d>;
}

impl token::Context for Context {
    type Slot = indices::SlotIndex;
    type Control = route::Control;

    const ZERO: Self::Slot = indices::SlotIndex::ZERO;
    const SHUTDOWN: Self::Control = route::SHUTDOWN;

    fn control(code: u8, slot: Self::Slot) -> Self::Control {
        route::Control::new(kind::Code::new(code), slot)
    }
}

impl host::Context for Context {
    type Key = flight::Echo;
    type Close<'d> = retire::Close<'d>;
    type Retire<'d> = retire::Retire<'d>;
    type Returned = Returned;

    fn read_key(raw: u64) -> Option<Self::Key> {
        Some(flight::Echo::from_inner(Wire::from_exposed(raw)?))
    }
}

const _: () = {
    assert!(flight::Echo::BITS == 56);
    assert!(route::SHIFT == 56);
    assert!(route::SLOT_BITS == 24);
    assert!(route::FRAMEWORK == u8::MAX);
};
