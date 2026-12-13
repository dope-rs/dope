use dope_core::dope_sys::io::{reactor::event::kind::Send, socket::msg};
use std::{borrow::Borrow, marker, mem, net};

use dope_core::{
    Errno,
    driver::{
        result,
        route::{self, Identity},
    },
    io::{datagram, datagram::source, transfer},
};
use o3::{
    buffer::{bytes::bounded, pool},
    mem::slot,
};

use crate::network::datagram::{Key, RejectCause, Tag};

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
    Flight(route::Operation<'d, Tag<ID, Send>, Send>),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Transfer<'d, ID: Identity> {
    pub(super) queued: owners::Queued<'d, ID>,
    pub(super) flight: route::Operation<'d, Tag<ID, Send>, Send>,
}

impl<'d, ID: Identity> Transfer<'d, ID> {
    pub const fn queued(self) -> owners::Queued<'d, ID> {
        self.queued
    }

    pub const fn flight(self) -> route::Operation<'d, Tag<ID, Send>, Send> {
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

    pub(super) fn fail(&mut self, error: result::SubmitError) {
        if self.can_accept() {
            *self = Self::Failed(error);
        }
    }

    pub(super) fn retirement(self) -> Outcome {
        match self {
            Self::Failed(error) => Outcome::Submit(error),
            Self::Ready | Self::Deferred | Self::Stopped => Outcome::Shutdown,
        }
    }
}

const _: () = assert!(mem::size_of::<bounded::Value<Vec<u8>>>() == mem::size_of::<Vec<u8>>());
const _: () =
    assert!(mem::size_of::<bounded::Value<pool::Cursor>>() == mem::size_of::<pool::Cursor>());
const _: () = assert!(
    mem::size_of::<bounded::Value<crate::Received<'_>>>() == mem::size_of::<crate::Received<'_>>()
);

const _: () = {
    assert!(size_of::<Outcome>() == if cfg!(target_os = "macos") { 24 } else { 8 });
};

pub struct Plain;
pub struct Sourced<G = ()>(marker::PhantomData<fn() -> G>);
pub struct Routed<'d, ID: Identity>(marker::PhantomData<Key<'d, ID>>);

pub trait Mode: Sealed {
    type Queued;
    type Selector;
    type Flight;

    fn prepare(control: Self::Queued) -> (Self::Selector, Self::Flight);
    fn attach<'a>(control: &'a mut Self::Flight, message: msg::Builder<'a>) -> msg::Builder<'a>;

    fn failed(_: Self::Flight, error: Errno) -> Outcome {
        Outcome::Failed(error)
    }
}

/// Destinations that preserve optional segmentation through queue admission.
pub trait Segmented: Mode<Selector = ()> {
    type Address: Borrow<net::SocketAddr>;
    fn control(address: Self::Address, segment: Option<datagram::GsoSegment>) -> Self::Queued;
}

impl Mode for Plain {
    type Queued = Option<datagram::GsoSegment>;
    type Selector = ();
    type Flight = Option<datagram::GsoControl>;

    fn prepare(control: Self::Queued) -> ((), Self::Flight) {
        ((), control.map(datagram::GsoControl::new))
    }

    fn failed(control: Self::Flight, error: Errno) -> Outcome {
        match control {
            Some(_) => Outcome::GsoFailed(error),
            None => Outcome::Failed(error),
        }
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

impl<'d, ID: Identity> Mode for Routed<'d, ID> {
    type Queued = Key<'d, ID>;
    type Selector = Self::Queued;
    type Flight = ();

    fn prepare(key: Self::Queued) -> (Self::Selector, ()) {
        (key, ())
    }

    fn attach<'a>(_: &'a mut Self::Flight, message: msg::Builder<'a>) -> msg::Builder<'a> {
        message
    }
}

impl Mode for Sourced {
    type Queued = source::Control;
    type Selector = ();
    type Flight = source::Control;

    fn prepare(control: Self::Queued) -> ((), Self::Flight) {
        ((), control)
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
    type Selector = ();
    type Flight = source::Segmented;

    fn prepare((source, segment): Self::Queued) -> ((), Self::Flight) {
        ((), source::Segmented::new(source, segment))
    }

    fn failed(control: Self::Flight, error: Errno) -> Outcome {
        match control.into_parts().1 {
            Some(_) => Outcome::GsoFailed(error),
            None => Outcome::Failed(error),
        }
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

    fn control(_: Self::Address, segment: Option<datagram::GsoSegment>) -> Self::Queued {
        segment
    }
}

impl Segmented for Sourced<source::Segmented> {
    type Address = source::Source;

    fn control(address: Self::Address, segment: Option<datagram::GsoSegment>) -> Self::Queued {
        (address.control(), segment)
    }
}

impl Sealed for Plain {}
impl<ID: Identity> Sealed for Routed<'_, ID> {}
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

impl<B> Payload<B> {
    pub fn take(owner: slot::Occupied<'_, Self>) -> bounded::Value<B> {
        owner.into_inner().value
    }
}
