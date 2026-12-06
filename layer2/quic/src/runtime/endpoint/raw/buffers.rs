use crate::{
    runtime::endpoint::{
        Payload,
        native::{Front, buffers::Entry},
        udp,
    },
    wire::packet::long::retry,
};
use dope::core::io::datagram;
use o3::{buffer, mem};

// SAFETY: admission consumes the same queue head, transferring its exact extent, residency and GSO shape.
unsafe impl<Q, B, R> mem::raw::Convert<datagram::raw::Payload<Payload<Q, B, R>>> for Front<'_> {
    fn into(self) -> datagram::raw::Payload<Payload<Q, B, R>> {
        self.0.remove().into_payload()
    }
}

// SAFETY: every variant retains its exact source extent and resident owner.
unsafe impl<Q: buffer::raw::Source, B: buffer::raw::Source, R> buffer::raw::Source
    for Payload<Q, B, R>
{
}

// SAFETY: admission consumes the original Retry suffix and allocation together.
unsafe impl<Q, B, R> mem::raw::Convert<Payload<Q, B, R>> for retry::Suffix {
    fn into(self) -> Payload<Q, B, R> {
        Payload::Retry(self)
    }
}

// SAFETY: no instance can expose a byte range.
unsafe impl buffer::raw::Source for udp::NoBuffer {}

// SAFETY: the occupied loan retains the same packet and source extent until conversion.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Entry<'_, Q> {}

// SAFETY: queue admission consumes the exclusive loan once and transfers that packet.
unsafe impl<Q, B, R> mem::raw::Convert<Payload<Q, B, R>> for Entry<'_, Q> {
    fn into(self) -> Payload<Q, B, R> {
        Payload::Pooled(self.0.take().0.1)
    }
}

// SAFETY: the Vec's source extent and resident allocation move unchanged after admission.
unsafe impl<Q, B, R> mem::raw::Convert<Payload<Q, B, R>> for Vec<u8> {
    fn into(self) -> Payload<Q, B, R> {
        Payload::Owned(self)
    }
}

// SAFETY: the receipt does not participate in the immutable native buffer extent.
unsafe impl<B: buffer::raw::Source, R> buffer::raw::Source for udp::Packet<B, R> {}

// SAFETY: the native owner retains both fields unchanged through retirement.
unsafe impl<Q, B, R> mem::raw::Convert<Payload<Q, B, R>> for udp::Packet<B, R> {
    fn into(self) -> Payload<Q, B, R> {
        Payload::Udp(self)
    }
}
