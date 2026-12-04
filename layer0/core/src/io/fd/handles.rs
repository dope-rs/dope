use std::{
    mem::{self, MaybeUninit},
    ops, ptr,
};

use dope_sys::{
    engine::admit::{self, Guard},
    io::reactor::event::kind::Socket,
};

use o3::buffer::{bytes::bounded::Value, storage::provided};

use crate::driver::route::indices;

use o3::mem::{Lease, Return, lease::Open, slot};

use crate::{
    Backend, driver,
    driver::{
        life::native::host::Host,
        result::{self, poll},
        retained::flight,
        route,
        route::table,
        schedule::ready,
    },
    io::{
        fd::{domain, identity, lease},
        socket::{StreamSpec, install::receive},
    },
};

const OWNER_SHIFT: u32 = route::SLOT_BITS;
const UNOWNED: u8 = route::FRAMEWORK;

/// A physical slot whose outbound owner is established by construction.
/// It preserves the ownership proof without decoding packed owner bits again.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct OwnedSlot(PhysicalSlot);

#[derive(Clone, Copy)]
#[repr(C, align(4))]
pub struct OutboundSlot {
    index: [u8; 3],
    owner: route::Id,
}

#[must_use = "accepted descriptor authority must be delivered or reclaimed"]
#[repr(transparent)]
pub struct Accepted(PhysicalSlot);

impl From<OutboundSlot> for OwnedSlot {
    fn from(slot: OutboundSlot) -> Self {
        Self(slot.into())
    }
}

impl From<&domain::Solo<identity::Identity<'_>>> for OwnedSlot {
    fn from(slot: &domain::Solo<identity::Identity<'_>>) -> Self {
        Self(slot.physical())
    }
}

impl From<OwnedSlot> for PhysicalSlot {
    fn from(slot: OwnedSlot) -> Self {
        slot.0
    }
}

impl OutboundSlot {
    pub(in crate::io::fd) fn new(index: indices::SlotIndex, owner: route::Id) -> Self {
        Self {
            index: index.into_le24(),
            owner,
        }
    }

    fn is_same(self, other: PhysicalSlot) -> bool {
        PhysicalSlot::from(self).0 == other.0
    }

    pub(in crate::io::fd) const fn owner(self) -> route::Id {
        self.owner
    }
}

impl From<OutboundSlot> for PhysicalSlot {
    fn from(slot: OutboundSlot) -> Self {
        Self(
            (u32::from(slot.owner.raw()) << OWNER_SHIFT)
                | u32::from_le_bytes([slot.index[0], slot.index[1], slot.index[2], 0]),
        )
    }
}

impl Accepted {
    pub(crate) fn physical(&self) -> PhysicalSlot {
        self.0
    }
}

#[repr(transparent)]
pub struct Descriptor<'d> {
    pub(in crate::io::fd) lease: lease::Lease<'d, lease::Active>,
}

/// A descriptor whose driver's receive pool has been validated for
/// datagram metadata and at least one payload byte.
///
/// This exact-descriptor proof cannot cross driver lifetimes or physical slots.
///
#[repr(transparent)]
pub struct Datagram<'d>(Descriptor<'d>);

/// An exclusive outbound descriptor slot which does not contain a socket yet.
pub struct SocketSlot<'d> {
    lease: lease::Lease<'d, lease::Unopened>,
}

impl<'d> Datagram<'d> {
    pub(crate) fn new(fd: Descriptor<'d>, _: receive::Capacity<'d>) -> Self {
        Self(fd)
    }
}

impl From<&Datagram<'_>> for PhysicalSlot {
    fn from(fd: &Datagram<'_>) -> Self {
        fd.0.slot()
    }
}

impl<'d> From<Datagram<'d>> for Descriptor<'d> {
    fn from(value: Datagram<'d>) -> Self {
        value.0
    }
}

impl<'d> ops::Deref for Datagram<'d> {
    type Target = Descriptor<'d>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<'d> Descriptor<'d> {
    pub(crate) fn from_slot(
        slot: domain::Solo<identity::Identity<'d>>,
        driver: driver::Reference<'d>,
    ) -> Self {
        Self {
            lease: lease::Lease::from_slot(slot, driver),
        }
    }

    pub(crate) fn slot(&self) -> PhysicalSlot {
        self.lease.slot()
    }

    pub fn index(&self) -> indices::SlotIndex {
        self.lease.slot().into()
    }

    pub fn driver(&self) -> driver::Reference<'d> {
        self.lease.driver()
    }

    pub fn ready_handle(&self) -> ready::Handle<'d> {
        self.lease.ready_handle()
    }
}

impl<'d> SocketSlot<'d> {
    pub(crate) fn from_claim(
        id: identity::Identity<'d, OutboundSlot>,
        driver: driver::Reference<'d>,
    ) -> Self {
        Self {
            lease: lease::Lease::<lease::Unopened>::from_claim(id, driver),
        }
    }

    pub(crate) fn outbound(&self) -> OutboundSlot {
        self.lease.outbound()
    }

    pub(crate) fn begin(self, flight: flight::Flight<'d, Socket>) -> Creation<'d> {
        let lease = self.lease.begin();
        Creation { lease, flight }
    }
}

const _: () = {
    assert!(mem::size_of::<PhysicalSlot>() == mem::size_of::<u32>());
    assert!(mem::size_of::<OwnedSlot>() == mem::size_of::<PhysicalSlot>());
    assert!(mem::size_of::<[u8; 3]>() * u8::BITS as usize == route::SLOT_BITS as usize);
    assert!(mem::align_of::<[u8; 3]>() == mem::align_of::<u8>());
    assert!(mem::size_of::<OutboundSlot>() == mem::size_of::<PhysicalSlot>());
    assert!(mem::align_of::<PhysicalSlot>() == mem::align_of::<u32>());
    assert!(mem::align_of::<OutboundSlot>() == mem::align_of::<PhysicalSlot>());
    assert!(mem::size_of::<Option<PhysicalSlot>>() == mem::size_of::<Option<u32>>());
};
const _: () = assert!(mem::size_of::<Retirement>() == mem::size_of::<u8>());
const _: () = assert!(mem::size_of::<Accepted>() == mem::size_of::<PhysicalSlot>());
const _: () = assert!(
    mem::size_of::<Descriptor<'_>>()
        <= mem::size_of::<
            Value<provided::raw::Slice<&'static mut [u8], provided::raw::Owner<'static, ()>>>,
        >()
);
const _: () =
    assert!(mem::size_of::<Descriptor<'_>>() == mem::size_of::<lease::Lease<'_, lease::Active>>());
const _: () = {
    assert!(mem::size_of::<Datagram<'_>>() == mem::size_of::<Descriptor<'_>>());
    assert!(mem::align_of::<Datagram<'_>>() == mem::align_of::<Descriptor<'_>>());
    assert!(mem::size_of::<Option<Datagram<'_>>>() == mem::size_of::<Option<Descriptor<'_>>>());
};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
/// Descriptor-table identity observed after its operation has been reclaimed.
pub struct PhysicalSlot(u32);

/// The descriptor's destination after its accepted delivery was relinquished.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reclaimed {
    Queued(PhysicalSlot),
    /// The native file table owns this slot until reactor teardown.
    Quarantined(PhysicalSlot),
}

/// Descriptor-table ownership class observed on a retirement completion.
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[repr(u8)]
pub enum Retirement {
    Close,
    Standalone,
}

impl PhysicalSlot {
    pub(in crate::io::fd) const fn from_index(index: indices::SlotIndex) -> Self {
        Self(((UNOWNED as u32) << OWNER_SHIFT) | index.raw())
    }

    pub(crate) fn owner(self) -> Option<route::Id> {
        self.route().app()
    }

    pub fn route(self) -> route::Route {
        route::Route::from_bits((self.0 >> OWNER_SHIFT) as u8)
    }
}

impl From<Accepted> for PhysicalSlot {
    fn from(accepted: Accepted) -> Self {
        accepted.0
    }
}

impl From<PhysicalSlot> for indices::SlotIndex {
    fn from(slot: PhysicalSlot) -> Self {
        Self::from_field(u64::from(slot.0))
    }
}

impl TryFrom<(indices::SlotIndex, table::Capacity)> for Accepted {
    type Error = (indices::SlotIndex, table::Capacity);

    fn try_from((index, end): (indices::SlotIndex, table::Capacity)) -> Result<Self, Self::Error> {
        if end.contains(index) {
            Ok(Self(PhysicalSlot::from_index(index)))
        } else {
            Err((index, end))
        }
    }
}

impl From<PhysicalSlot> for [u8; 3] {
    fn from(slot: PhysicalSlot) -> Self {
        indices::SlotIndex::from(slot).into_le24()
    }
}

impl From<OutboundSlot> for [u8; 3] {
    fn from(slot: OutboundSlot) -> Self {
        slot.index
    }
}

impl From<PhysicalSlot> for u32 {
    fn from(slot: PhysicalSlot) -> Self {
        slot.0 & route::SLOT_MASK as u32
    }
}

#[must_use = "created socket must be activated or reclaimed"]
#[repr(C)]
/// The successful kernel half of one driver-scoped socket creation.
///
/// Its invariant driver lifetime cannot be shortened into another scope.
///
pub struct CreatedSlot<'d> {
    pub(in crate::io::fd) inner: Lease<Discard<'d>, Open>,
}

pub(in crate::io::fd) struct Discard<'d> {
    pub(in crate::io::fd) driver: driver::Reference<'d>,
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
    ) -> Result<
        (),
        admit::Error<<Backend as admit::Native>::Error<(flight::Echo, admit::Cause<poll::Cause>)>>,
    > {
        self.flight.try_cancel(driver).map(|_| ())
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
        // SAFETY: native capacity admission cannot change this flight free list.
        // The checked head remains borrowed until the admitted reserve below.
        let front = unsafe { slots.front(target.operation::<Socket>()) }?;
        let native = driver.native().try_admit()?;
        let pending = flight::Reserved::from(front);
        Guard::<Host<Backend>>::socket(
            native,
            reserved.outbound(),
            socket.domain(),
            flight::Echo::from(&pending),
        );
        Ok(reserved.begin(pending.into()))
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
    pub fn join<'slot>(
        made: slot::Occupied<'_, Self>,
        mut creating: slot::Occupied<'slot, Creation<'d>>,
        token: route::Erased<'d, Socket>,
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
