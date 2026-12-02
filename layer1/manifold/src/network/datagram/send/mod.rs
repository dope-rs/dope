use std::{marker, mem, net};

use dope_core::{
    driver::{
        result,
        route::{Identity, indices},
    },
    io::{datagram, datagram::source, recv, socket::msg, transfer},
};
use o3::buffer::{bytes::bounded, pool};

use crate::network::datagram::RejectCause;

pub(super) mod flights;
pub mod owners;
pub(super) mod pending;
mod sealed;
pub(super) use sealed::Sealed;
pub enum Outcome {
    Sent(transfer::Len),
    Failed(dope_core::Errno),
    /// A native failure of a segmented send.
    GsoFailed(dope_core::Errno),
    Submit(result::SubmitError),
    Shutdown,
}

impl From<Result<transfer::Len, dope_core::Errno>> for Outcome {
    fn from(outcome: Result<transfer::Len, dope_core::Errno>) -> Self {
        match outcome {
            Ok(bytes) => Self::Sent(bytes),
            Err(error) => Self::Failed(error),
        }
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq)]
pub enum Owner<'d, ID: Identity> {
    Queued(owners::Queued<'d, ID>),
    Flight(owners::Flight<'d, ID>),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Transfer<'d, ID: Identity> {
    pub(super) queued: owners::Queued<'d, ID>,
    pub(super) flight: owners::Flight<'d, ID>,
}

impl<'d, ID: Identity> Transfer<'d, ID> {
    pub const fn queued(self) -> owners::Queued<'d, ID> {
        self.queued
    }

    pub const fn flight(self) -> owners::Flight<'d, ID> {
        self.flight
    }
}

pub struct Payload<B> {
    pub destination: net::SocketAddr,
    pub value: bounded::Value<B>,
}

impl<B: AsRef<[u8]>> AsRef<[u8]> for Payload<B> {
    fn as_ref(&self) -> &[u8] {
        self.value.as_ref()
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Phase {
    Ready,
    Deferred,
    Failed(result::SubmitError),
    Stopped,
}

impl Phase {
    pub(super) fn can_accept(self) -> bool {
        self.rejection().is_none()
    }

    pub(super) fn rejection(self) -> Option<RejectCause> {
        match self {
            Self::Ready | Self::Deferred => None,
            Self::Failed(error) => Some(RejectCause::Submit(error)),
            Self::Stopped => Some(RejectCause::Inactive),
        }
    }

    pub(super) fn stop(&mut self) {
        if self.can_accept() {
            *self = Self::Stopped;
        }
    }

    pub(super) fn retirement(self) -> Outcome {
        match self {
            Self::Failed(error) => Outcome::Submit(error),
            Self::Ready | Self::Deferred | Self::Stopped => Outcome::Shutdown,
        }
    }
}

pub(super) struct Queued<'d, B = pool::Cursor, M: Mode = Plain> {
    pub(super) payload: Payload<B>,
    pub(super) charge: Option<o3::buffer::resident::Charge<'d>>,
    pub(super) control: M::Queued,
}

const _: () = assert!(mem::size_of::<bounded::Value<Vec<u8>>>() == mem::size_of::<Vec<u8>>());
const _: () =
    assert!(mem::size_of::<bounded::Value<pool::Cursor>>() == mem::size_of::<pool::Cursor>());
const _: () =
    assert!(mem::size_of::<bounded::Value<recv::Lease<'_>>>() == mem::size_of::<recv::Lease<'_>>());

const _: () = {
    assert!(mem::size_of::<Outcome>() == 8);
};

pub struct Plain;
pub struct Sourced<G = ()>(marker::PhantomData<fn() -> G>);
#[non_exhaustive]
pub struct Routed;

pub trait Mode: Sealed {
    type Queued;
    type Flight;

    fn prepare(control: Self::Queued) -> Self::Flight;
    fn attach<'a>(control: &'a mut Self::Flight, message: msg::Builder<'a>) -> msg::Builder<'a>;

    fn is_gso(_: Self::Flight) -> bool {
        false
    }
}

/// Destinations that preserve optional segmentation through queue admission.
pub trait Segmented: Mode {
    type Address;

    fn address(address: &Self::Address) -> net::SocketAddr;
    fn control(address: Self::Address, segment: Option<datagram::GsoSegment>) -> Self::Queued;
}

impl Mode for Plain {
    type Queued = Option<datagram::GsoSegment>;
    type Flight = Option<datagram::GsoControl>;

    fn prepare(control: Self::Queued) -> Self::Flight {
        control.map(datagram::GsoControl::new)
    }

    fn is_gso(control: Self::Flight) -> bool {
        control.is_some()
    }

    fn attach<'a>(
        control: &'a mut Self::Flight,
        mut message: msg::Builder<'a>,
    ) -> msg::Builder<'a> {
        if let Some(control) = control {
            control.attach(&mut message);
        }
        message
    }
}

impl Mode for Routed {
    type Queued = indices::SlotIndex;
    type Flight = indices::SlotIndex;

    fn prepare(control: Self::Queued) -> Self::Flight {
        control
    }

    fn attach<'a>(_: &'a mut Self::Flight, message: msg::Builder<'a>) -> msg::Builder<'a> {
        message
    }
}

impl Mode for Sourced {
    type Queued = source::Control;
    type Flight = source::Control;

    fn prepare(control: Self::Queued) -> Self::Flight {
        control
    }

    fn attach<'a>(
        control: &'a mut Self::Flight,
        mut message: msg::Builder<'a>,
    ) -> msg::Builder<'a> {
        message.control(<source::Control as AsRef<[u8]>>::as_ref(control));
        message
    }
}

impl Mode for Sourced<source::Segmented> {
    type Queued = (source::Control, Option<datagram::GsoSegment>);
    type Flight = source::Segmented;

    fn prepare((source, segment): Self::Queued) -> Self::Flight {
        source::Segmented::new(source, segment)
    }

    fn is_gso(control: Self::Flight) -> bool {
        control.into_parts().1.is_some()
    }

    fn attach<'a>(
        control: &'a mut Self::Flight,
        mut message: msg::Builder<'a>,
    ) -> msg::Builder<'a> {
        control.attach(&mut message);
        message
    }
}

impl Segmented for Plain {
    type Address = net::SocketAddr;

    fn address(address: &Self::Address) -> net::SocketAddr {
        *address
    }

    fn control(_: Self::Address, segment: Option<datagram::GsoSegment>) -> Self::Queued {
        segment
    }
}

impl Segmented for Sourced<source::Segmented> {
    type Address = source::Source;

    fn address(address: &Self::Address) -> net::SocketAddr {
        address.peer()
    }

    fn control(address: Self::Address, segment: Option<datagram::GsoSegment>) -> Self::Queued {
        (address.control(), segment)
    }
}

impl Sealed for Plain {}
impl Sealed for Routed {}
impl Sealed for Sourced {}
impl Sealed for Sourced<source::Segmented> {}

const _: () = {
    assert!(mem::size_of::<Sourced>() == 0);
    assert!(mem::size_of::<Sourced<source::Segmented>>() == 0);
    assert!(
        mem::size_of::<<Plain as Mode>::Queued>() == mem::size_of::<Option<datagram::GsoSegment>>()
    );
    assert!(mem::size_of::<<Sourced as Mode>::Queued>() == mem::size_of::<source::Control>());
    assert!(mem::size_of::<<Sourced as Mode>::Flight>() == mem::size_of::<source::Control>());
};

mod raw {
    use super::{Mode, Payload, Queued};
    use o3::{buffer::bytes::bounded, mem::slot};
    use std::{mem::MaybeUninit, ptr};

    impl<B> Payload<B> {
        pub fn take(mut owner: slot::Occupied<'_, Self>) -> bounded::Value<B> {
            let pointer = ptr::NonNull::from(owner.get_mut());
            let _ = owner.into_uninit();
            // SAFETY: the consumed slot owns this initialized field; the address has no destructor.
            unsafe { ptr::addr_of!((*pointer.as_ptr()).value).read() }
        }
    }

    impl<'d, B, M: Mode> Queued<'d, B, M> {
        pub(in crate::network::datagram) fn retire<'slot>(
            mut owner: slot::Occupied<'slot, Self>,
        ) -> slot::Occupied<'slot, Payload<B>> {
            let pointer = ptr::NonNull::from(owner.get_mut());
            let _ = owner.into_uninit();
            // SAFETY: the queue detached this exact entry and the slot keeps its exclusive loan.
            // The charge and control are consumed once; the payload keeps the remaining destructor.
            unsafe {
                drop(ptr::addr_of!((*pointer.as_ptr()).charge).read());
                drop(ptr::addr_of!((*pointer.as_ptr()).control).read());
                let payload = ptr::addr_of_mut!((*pointer.as_ptr()).payload)
                    .cast::<MaybeUninit<Payload<B>>>();
                slot::raw::Vacant::new(&mut *payload).assume_init()
            }
        }
    }
}
