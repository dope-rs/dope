use std::mem;

use dope_sys::{
    engine::admit::{self, Guard},
    io::reactor::event::kind::Socket,
};
use o3::mem::{Lease, lease::Open, slot};

use crate::{
    driver::{self, life::native::Context, result, retained::flight, route, schedule::ready},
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
    pub fn try_cancel<'a>(
        &self,
        driver: impl Into<driver::Sender<'a, 'd>>,
    ) -> Result<(), admit::Error<crate::CancelRejection>>
    where
        'd: 'a,
    {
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
        Guard::<Context>::socket(
            native,
            reserved.outbound(),
            socket.domain(),
            (&pending).into(),
        );
        Ok(Self {
            lease: reserved.lease.begin(),
            flight: pending.into(),
        })
    }

    /// Consumes the original creation after its native authority is quiescent.
    pub fn detach(self) {
        drop(self.flight);
        drop(self.lease);
    }
}

impl<'d> CreatedSlot<'d> {
    pub fn join(
        made: slot::Occupied<'_, Self>,
        creating: Creation<'d>,
        token: route::Erased<'d, Socket>,
    ) -> Result<Descriptor<'d>, Creation<'d>> {
        if !creating.flight.matches(token)
            || PhysicalSlot::from(*made.inner.item()) != creating.lease.slot()
        {
            return Err(creating);
        }
        let _ = made.into_uninit();
        let lease = creating.lease.activate();
        drop(creating.flight);
        Ok(Descriptor { lease })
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
