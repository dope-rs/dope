use std::{
    mem::{self, MaybeUninit},
    ptr,
};

use dope_sys::engine::admit::Guard;
use o3::mem::{Lease, Return, lease::Open, slot};

use crate::{
    Backend,
    driver::{
        self,
        life::native::host::Host,
        result,
        retained::{flight, flight::cancel},
        route::{self, kind},
        schedule::ready,
    },
    io::{
        fd::{
            domain,
            handles::{Admission, Descriptor, OutboundSlot, SocketSlot},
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
    inner: Lease<Discard<'d>, Open>,
}

struct Discard<'d> {
    driver: driver::Reference<'d>,
}

/// An outbound descriptor slot whose socket creation is in flight.
///
/// Its invariant driver lifetime cannot be shortened into another scope.
///
#[repr(C)]
pub struct Creation<'d> {
    pub(super) lease: lease::Lease<'d, lease::Creating>,
    pub(super) flight: flight::Flight<'d, kind::Socket>,
}

impl<'d> Creation<'d> {
    pub fn try_cancel(&mut self, driver: &mut driver::Local<'d>) -> Result<(), cancel::Error> {
        self.flight.try_cancel(driver).map(|_| ())
    }

    pub fn matches(&self, token: route::Erased<'d, kind::Socket>) -> bool {
        self.flight.matches(token)
    }

    pub fn ready_handle(&self) -> ready::Handle<'d> {
        self.lease.ready_handle()
    }

    pub fn try_new<ID: route::Tag + route::Select<kind::Socket>>(
        driver: &mut driver::Local<'d>,
        slots: &flight::Slots<'d, ID>,
        request: route::Bound<'d, ID, SocketSlot<'d>>,
        socket: StreamSpec,
    ) -> Result<Self, result::SubmitError> {
        let (target, socket_slot) = request.into_parts();
        // SAFETY: native capacity admission cannot change this flight free list.
        // The checked head remains borrowed until the admitted reserve below.
        let front = unsafe { slots.front(target.operation::<kind::Socket>()) }?;
        let native = driver.native().try_admit()?;
        let reserved = front.reserve();
        Guard::<Host<Backend>>::socket(
            native,
            socket_slot.outbound(),
            socket.domain(),
            reserved.key(),
        );
        Ok(socket_slot.begin(reserved.commit()))
    }

    /// Consumes the original creation after its native authority is quiescent.
    pub fn detach(mut owner: slot::Occupied<'_, Self>) {
        let value = ptr::from_mut(owner.get_mut());
        drop(owner.into_uninit());
        // SAFETY: the affine slot owns both initialized fields. The flight is
        // retired before the descriptor lease; the backing no longer drops Self.
        unsafe {
            ptr::drop_in_place(&raw mut (*value).flight);
            ptr::drop_in_place(&raw mut (*value).lease);
        }
    }
}

impl<'d> CreatedSlot<'d> {
    pub(in crate::io) fn complete(
        creation: domain::Creation,
        driver: driver::Reference<'d>,
    ) -> Admission<Self> {
        let slot = *creation.as_ref();
        match driver.descriptors().complete(creation) {
            domain::Create::Deliver => Admission::Ready(Self {
                inner: Lease::open(Discard { driver }, slot),
            }),
            domain::Create::Retired => Admission::Retired(()),
        }
    }

    pub fn join<'slot>(
        made: slot::Occupied<'_, Self>,
        mut creating: slot::Occupied<'slot, Creation<'d>>,
        token: route::Erased<'d, kind::Socket>,
    ) -> Result<slot::Occupied<'slot, Descriptor<'d>>, slot::Occupied<'slot, Creation<'d>>> {
        if !creating.flight.matches(token) || !made.inner.item().is_same(creating.lease.slot()) {
            return Err(creating);
        }
        let value = ptr::from_mut(creating.get_mut());
        drop(made.into_uninit());
        drop(creating.into_uninit());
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

impl Return for Discard<'_> {
    type Item = OutboundSlot;

    fn return_item(self, slot: Self::Item) {
        self.driver.descriptors().discard(slot);
    }
}

const _: () = {
    assert!(mem::size_of::<CreatedSlot<'_>>() == mem::size_of::<Descriptor<'_>>());
    assert!(mem::align_of::<CreatedSlot<'_>>() == mem::align_of::<Descriptor<'_>>());
    assert!(
        mem::size_of::<Admission<CreatedSlot<'_>>>() == mem::size_of::<Option<CreatedSlot<'_>>>()
    );
    assert!(mem::size_of::<Admission<CreatedSlot<'_>>>() == mem::size_of::<CreatedSlot<'_>>());
    assert!(mem::align_of::<Admission<CreatedSlot<'_>>>() == mem::align_of::<CreatedSlot<'_>>());
};
const _: () = {
    assert!(
        mem::size_of::<Creation<'_>>()
            == mem::size_of::<lease::Lease<'_, lease::Creating>>()
                + mem::size_of::<flight::Flight<'_, kind::Socket>>()
    );
    assert!(mem::offset_of!(Creation<'_>, lease) == 0);
    assert!(mem::align_of::<Creation<'_>>() == mem::align_of::<Descriptor<'_>>());
    assert!(mem::size_of::<Creation<'_>>() >= mem::size_of::<Descriptor<'_>>());
};
