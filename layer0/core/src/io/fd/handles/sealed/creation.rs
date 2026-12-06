use std::{
    mem::{self, MaybeUninit},
    ptr,
};

use dope_sys::{
    engine::admit::{self, Guard},
    io::reactor::event::kind::Socket,
};
use o3::mem::{Lease, lease::Open, slot};

use crate::{
    Backend,
    driver::{self, life::native::host::Host, result, retained::flight, route, schedule::ready},
    io::{
        fd::{
            handles::{Descriptor, Discard, PhysicalSlot, SocketSlot},
            lease,
        },
        socket::StreamSpec,
    },
};

#[must_use = "created socket must be activated or reclaimed"]
#[repr(C)]
/// The successful kernel half of one driver-scoped socket creation.
///
/// Its invariant driver lifetime cannot be shortened into another scope.
///
pub struct CreatedSlot<'d> {
    pub(in crate::io::fd) inner: Lease<Discard<'d>, Open>,
}

/// An outbound descriptor slot whose socket creation is in flight.
///
/// Its invariant driver lifetime cannot be shortened into another scope.
///
#[repr(C)]
pub struct Creation<'d> {
    lease: lease::Lease<'d, lease::Creating>,
    flight: flight::Flight<'d, Socket>,
}

impl<'d> Creation<'d> {
    pub fn try_cancel(
        &mut self,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), admit::Error<crate::CancelRejection>> {
        self.flight.try_cancel(driver)?;
        Ok(())
    }

    pub fn matches(&self, token: route::Erased<'d, Socket>) -> bool {
        self.flight.matches(token)
    }

    pub fn ready_handle(&self) -> ready::Handle<'d> {
        self.lease.ready_handle()
    }

    pub fn try_new<ID: route::Tag + route::Select<Socket>>(
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, ID>,
        request: route::Bound<'d, ID, SocketSlot<'d>>,
        socket: StreamSpec,
    ) -> Result<Self, result::SubmitError> {
        let (target, reserved) = request.into_parts();
        let (native, pending) = slots.admit(driver, target.operation::<Socket>())?;
        Guard::<Host<Backend>>::socket(
            native,
            reserved.outbound(),
            socket.domain(),
            flight::Echo::from(&pending),
        );
        Ok(Self {
            lease: reserved.lease.begin(),
            flight: pending.into(),
        })
    }

    /// Consumes the original creation after its native authority is quiescent.
    pub fn detach(owner: slot::Occupied<'_, Self>) {
        let value = owner.into_uninit().get_mut().as_mut_ptr();
        // SAFETY: the affine slot owns both initialized fields. The flight is
        // retired before the descriptor lease; the backing no longer drops Self.
        unsafe {
            ptr::drop_in_place(&raw mut (*value).flight);
            ptr::drop_in_place(&raw mut (*value).lease);
        }
    }
}

impl<'d> CreatedSlot<'d> {
    pub fn join<'slot>(
        made: slot::Occupied<'_, Self>,
        creating: slot::Occupied<'slot, Creation<'d>>,
        token: route::Erased<'d, Socket>,
    ) -> Result<slot::Occupied<'slot, Descriptor<'d>>, slot::Occupied<'slot, Creation<'d>>> {
        if !creating.flight.matches(token)
            || PhysicalSlot::from(*made.inner.item()) != creating.lease.slot()
        {
            return Err(creating);
        }
        made.into_uninit();
        let value = creating.into_uninit().get_mut().as_mut_ptr();
        // SAFETY: both matching halves are consumed. Creation has a checked
        // descriptor-sized, aligned prefix; only its lease encoding changes.
        // Activation precedes flight release, as on the native creation path.
        unsafe {
            let lease = (&raw const (*value).lease).read().activate();
            ptr::drop_in_place(&raw mut (*value).flight);
            Ok(
                slot::raw::Vacant::new(&mut *value.cast::<MaybeUninit<Descriptor<'d>>>())
                    .insert(Descriptor { lease }),
            )
        }
    }
}

const _: () = {
    assert!(mem::size_of::<CreatedSlot<'_>>() == mem::size_of::<Descriptor<'_>>());
    assert!(mem::align_of::<CreatedSlot<'_>>() == mem::align_of::<Descriptor<'_>>());
};
const _: () = {
    assert!(
        mem::size_of::<Creation<'_>>()
            == mem::size_of::<lease::Lease<'_, lease::Creating>>()
                + mem::size_of::<flight::Flight<'_, Socket>>()
    );
    assert!(mem::offset_of!(Creation<'_>, lease) == 0);
    assert!(mem::align_of::<Creation<'_>>() == mem::align_of::<Descriptor<'_>>());
    assert!(mem::size_of::<Creation<'_>>() >= mem::size_of::<Descriptor<'_>>());
};
